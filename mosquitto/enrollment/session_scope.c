#include <mosquitto.h>
#include <stdio.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <unistd.h>
#include <string.h>

#define PREFIX "ukmesh-enroll/"
static mosquitto_plugin_id_t *plugin;
static int marker = -1;

int mosquitto_plugin_version(int count, const int *versions)
{
    for (int i = 0; i < count; i++) if (versions[i] == 5) return 5;
    return -1;
}

static int scope_session(int event, void *data, void *unused)
{
    (void)event;
    (void)unused;
    struct mosquitto_evt_basic_auth *auth = data;
    const char *id = mosquitto_client_id(auth->client);
    const char *user = auth->username;
    if (!id) return MOSQ_ERR_AUTH;
    if (!strncmp(id, PREFIX, sizeof(PREFIX) - 1)) {
        // Mosquitto rechecks connected clients on SIGHUP using their rewritten
        // ID. Only the broker's registered connection may reuse that identity.
        const char *owner = id + sizeof(PREFIX) - 1;
        if (!user || mosquitto_client(id) != auth->client) return MOSQ_ERR_AUTH;
        size_t len = strlen(user);
        if (strncmp(owner, user, len) || owner[len] != '/') return MOSQ_ERR_AUTH;
        return MOSQ_ERR_PLUGIN_DEFER;  // Revalidate via the current password file.
    }
    if (!user) return MOSQ_ERR_PLUGIN_DEFER;
    const int legacy = !strncmp(user, "obs-", 4) && strlen(user) == 28
            && strspn(user + 4, "0123456789abcdef") == 24;
    const int named = !strncmp(user, "obs.", 4) && user[4] >= 'a' && user[4] <= 'z'
            && strlen(user) <= 28 && user[4 + strspn(user + 4, "abcdefghijklmnopqrstuvwxyz0123456789-")] == '\0';
    if (!legacy && !named) {
        size_t len = strlen(user);
        if (!len || len > 24 || user[0] < 'a' || user[0] > 'z'
                || strspn(user, "abcdefghijklmnopqrstuvwxyz0123456789-") != len) return MOSQ_ERR_PLUGIN_DEFER;
        char path[sizeof("/mosquitto/config/enrolled-users/") + 24];
        snprintf(path, sizeof(path), "/mosquitto/config/enrolled-users/%s", user);
        struct stat entry;
        if (lstat(path, &entry) < 0) return errno == ENOENT ? MOSQ_ERR_PLUGIN_DEFER : MOSQ_ERR_AUTH;
        if (!S_ISREG(entry.st_mode)) return MOSQ_ERR_AUTH;
    }
    char scoped[256];
    int size = snprintf(scoped, sizeof(scoped), PREFIX "%s/%s", user, id);
    if (size < 0 || (size_t)size >= sizeof(scoped)) return MOSQ_ERR_AUTH;
    if (mosquitto_set_clientid(auth->client, scoped) != MOSQ_ERR_SUCCESS) return MOSQ_ERR_AUTH;
    // Credential validation remains the responsibility of the password file.
    return MOSQ_ERR_PLUGIN_DEFER;
}

int mosquitto_plugin_init(mosquitto_plugin_id_t *id, void **data, struct mosquitto_opt *options, int count)
{
    (void)data; (void)options; (void)count;
    // The enrollment worker admits new accounts only while this broker holds
    // the lock in their shared, broker-owned log volume.
    marker = open("/mosquitto/log/.ukmesh-session-scope-v3", O_CREAT | O_RDWR | O_NOFOLLOW, 0600);
    if (marker < 0 || flock(marker, LOCK_EX | LOCK_NB) != 0) return MOSQ_ERR_INVAL;
    plugin = id;
    return mosquitto_callback_register(id, MOSQ_EVT_BASIC_AUTH, scope_session, NULL, NULL);
}

int mosquitto_plugin_cleanup(void *data, struct mosquitto_opt *options, int count)
{
    (void)data; (void)options; (void)count;
    if (marker >= 0) close(marker);
    return mosquitto_callback_unregister(plugin, MOSQ_EVT_BASIC_AUTH, scope_session, NULL);
}
