import { checkDevice, expectOk, readWifiStatus, serialText, type McrsConsole } from './serial.js';
import { devMqttUrl, devPacketTopic } from '../../config/mcrsBroker.js';

export type RepeaterSettings = {
  ssid: string;
  wifiPassword: string;
  name: string;
  adminPassword: string;
  confirmPassword: string;
  region: string;
  ownerInfo: string;
  latitude: string;
  longitude: string;
  iata: string;
};
export const requiredIata = /^[A-Z]{3}$/;
const coordinate = (value: string, limit: number) =>
  /^-?\d{1,3}(?:\.\d{1,6})?$/.test(value) && Math.abs(Number(value)) <= limit;

export function repeaterSettingsError(settings: RepeaterSettings, wifi = true, requireArea = true): string | undefined {
  const { ssid, wifiPassword, name, adminPassword, confirmPassword, region, ownerInfo, latitude, longitude, iata } = settings;
  if (wifi && !serialText(ssid, 1, 32)) return 'Enter a Wi-Fi name up to 32 bytes without leading or trailing spaces.';
  if (wifi && !serialText(wifiPassword, 8, 63)) return 'Enter a Wi-Fi password between 8 and 63 bytes without leading or trailing spaces.';
  if (!serialText(name, 1, 31) || /[\[\]\\:,?*]/.test(name)) return 'Enter a repeater name up to 31 bytes. Leave out brackets, backslashes, colons, commas, question marks and asterisks.';
  if (!serialText(adminPassword, 8, 64) || adminPassword === 'meshcore') return 'Choose a new admin password between 8 and 64 bytes without leading or trailing spaces.';
  if (wifi && adminPassword === wifiPassword) return 'Choose an admin password different from your Wi-Fi password.';
  if (adminPassword !== confirmPassword) return 'The admin passwords do not match.';
  if (region && !/^[a-z0-9][a-z0-9-]{0,29}$/.test(region)) return 'Use lowercase letters, digits and hyphens in the MeshCore region.';
  if (!serialText(ownerInfo, 0, 119) || ownerInfo.includes('|')) return 'Use a single line of up to 119 bytes for the public owner note.';
  if ((latitude || longitude) && (!coordinate(latitude, 90) || !coordinate(longitude, 180))) {
    return 'Enter both public coordinates in decimal degrees, with up to six decimal places.';
  }
  if (requireArea && !requiredIata.test(iata)) return 'Enter a three-letter IATA area code, such as NCL.';
}

export async function writeRepeaterSettings(command: McrsConsole, expectedKey: string, settings: RepeaterSettings) {
  const error = repeaterSettingsError(settings);
  if (error) throw new Error(error);
  await checkDevice(command, expectedKey);
  const { ssid, wifiPassword, name, adminPassword, region, ownerInfo, latitude, longitude } = settings;
  const set = (commandText: string, label: string) => command(commandText, expectOk, label);
  await set('set wifi.ssid ' + ssid, 'saving the Wi-Fi name');
  await set('set wifi.pass ' + wifiPassword, 'saving the Wi-Fi password');
  await set('set password ' + adminPassword, 'saving the admin password');
  await set('set name ' + name, 'naming the repeater');
  await set('set radio 869.618,62.5,8,8', 'setting the EU/UK Narrow radio profile');
  await set('set tx 14', 'setting transmit power');
  await set('set dutycycle 10', 'setting the duty cycle');
  if (region) {
    await set('region put ' + region, 'adding the MeshCore region');
    await set('region allowf ' + region, 'enabling region flood forwarding');
    await command('region default ' + region, line => line === 'Default scope is now ' + region, 'setting the default advert region');
  }
  if (ownerInfo) await set('set owner.info ' + ownerInfo, 'saving the public owner note');
  if (latitude && longitude) {
    await set('set lat ' + latitude, 'saving public latitude');
    await set('set lon ' + longitude, 'saving public longitude');
  }
  await set('reboot', 'restarting the repeater');
}

export async function writeMqttSettings(command: McrsConsole, expectedKey: string, iata: string, username: string, password: string) {
  if (!requiredIata.test(iata) || !serialText(username, 1, 64) || /[\s/+#]/.test(username)
    || !serialText(password, 1, 128) || password === '""') {
    throw new Error('Check your MQTT username, password and IATA area code.');
  }
  await checkDevice(command, expectedKey);
  if (!await readWifiStatus(command)) throw new Error('Connect the repeater to Wi-Fi before applying MQTT settings.');

  // The pinned firmware applies changes only at restart. Clear the old
  // endpoint first so an interrupted write cannot send credentials to it on boot.
  const set = (setting: string, value: string) => command(`set mqtt.1.${setting} ${value}`, expectOk, 'saving DEV MQTT settings');
  await set('host', '""');
  await set('auth', 'password');
  await set('username', username);
  await set('password', password);
  await set('iata', iata);
  await set('topic.root', devPacketTopic);
  await set('host', devMqttUrl);
  await command('mqtt restart', expectOk, 'reconnecting MQTT');
}
