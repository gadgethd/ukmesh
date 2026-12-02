"""Exercise both public beacon proxies using an isolated nginx and a stub collector."""

from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]


class StatsBeaconTests(unittest.TestCase):
    def check_config(self, name):
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            prefix = Path(directory)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            config = (ROOT / name).read_text()
            config = config.replace("listen 80;", "")
            config = config.replace("listen 8080;", f"listen 127.0.0.1:{port};")
            config = config.replace("/etc/nginx/snippets/security-headers.conf",
                                    str(ROOT / "nginx.security-headers.conf"))
            config = config.replace("http://100.122.83.39:3012", "http://unix:collector.sock:")
            (prefix / "nginx.conf").write_text(f"""
                daemon off;
                master_process off;
                pid nginx.pid;
                error_log stderr warn;
                events {{}}
                http {{
                    access_log off;
                    client_body_temp_path client;
                    proxy_temp_path proxy;
                    fastcgi_temp_path fastcgi;
                    uwsgi_temp_path uwsgi;
                    scgi_temp_path scgi;
                    server {{
                        listen unix:collector.sock;
                        access_log collector.log;
                        location = /api/send {{ return 204; }}
                        location = /script.js {{ return 200 'tracker'; }}
                    }}
                    {config}
                }}
            """)

            def request(path="/_stats/api/send", source="127.0.0.1", headers=None):
                with closing(HTTPConnection("127.0.0.1", port, timeout=2,
                                            source_address=(source, 0))) as conn:
                    conn.request("POST" if path.endswith("/send") else "GET",
                                 path, headers=headers or {})
                    return conn.getresponse().status

            with subprocess.Popen(["nginx", "-p", directory,
                                   "-c", "nginx.conf", "-e", "stderr"], cwd=prefix) as nginx:
                try:
                    for _ in range(100):
                        self.assertIsNone(nginx.poll(), "nginx exited during startup")
                        try:
                            self.assertEqual(request("/_stats/script.js"), 200)
                            break
                        except ConnectionRefusedError:
                            time.sleep(0.02)
                    else:
                        self.fail("nginx did not start")

                    for _ in range(11):  # First beacon plus the immediate burst.
                        self.assertEqual(request(), 204)
                    self.assertEqual(request(headers={"CF-Connecting-IP": "192.0.2.1",
                                                      "X-Forwarded-For": "192.0.2.1"}), 429)
                    self.assertEqual(request(source="127.0.0.2"), 204)
                    self.assertEqual(request("/_stats/script.js"), 200)
                    time.sleep(1.1)
                    self.assertEqual(request(), 204)
                finally:
                    nginx.terminate()

            arrivals = (prefix / "collector.log").read_text().splitlines()
            self.assertEqual(sum('"POST /api/send ' in line for line in arrivals), 13)

    def test_app(self):
        self.check_config("nginx.app.conf")

    def test_website(self):
        self.check_config("nginx.website.conf")


if __name__ == "__main__":
    unittest.main()
