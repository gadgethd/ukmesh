# Public companion compute POSTs: the same header hygiene as public-proxy.inc
# (no visitor session, cookies or auth headers forwarded) but the request body
# is passed through — the decoder, path inspector and packet-observation batch
# handlers read JSON bodies.
proxy_http_version 1.1;
proxy_set_header Host $http_host;
proxy_set_header Cookie "";
proxy_set_header Authorization "";
proxy_set_header X-Forwarded-Host "";
proxy_set_header X-Forwarded-For "";
proxy_set_header X-Real-IP "";
proxy_hide_header Set-Cookie;
proxy_connect_timeout 2s;
proxy_send_timeout 15s;
proxy_read_timeout 30s;
proxy_redirect off;
client_max_body_size 64k;
