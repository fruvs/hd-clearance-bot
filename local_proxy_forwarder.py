#!/usr/bin/env python3
"""
Simple HTTP/HTTPS proxy forwarder that handles upstream proxy authentication.

This script creates a local proxy server on 127.0.0.1:PORT that forwards all
requests to an authenticated upstream proxy. The local proxy accepts connections
without authentication, making it usable with browsers that don't support
authenticated proxies (like Chrome via --proxy-server flag).

Usage:
    python local_proxy_forwarder.py --port 8888 --upstream http://user:pass@host:port

The script runs until terminated and logs to stderr.
"""

import argparse
import atexit
import base64
import json
import os
import select
import socket
import sys
import threading
import time
from urllib.parse import urlparse, unquote


class Meter:
    """
    Counts the bytes that actually cross the upstream proxy.

    Residential proxy bandwidth is metered and paid for, so a scan needs to know
    what it is spending while it spends it -- after the fact is too late to stop.
    This is the one place every byte passes through regardless of which browser
    or code path produced it, which makes it the only honest place to count.
    """

    def __init__(self, path: str = None):
        self.path = path
        self.up = 0
        self.down = 0
        self._lock = threading.Lock()
        self._dirty = False
        if path:
            atexit.register(self.flush)
            t = threading.Thread(target=self._flush_loop, daemon=True)
            t.start()

    def add_up(self, n: int):
        with self._lock:
            self.up += n
            self._dirty = True

    def add_down(self, n: int):
        with self._lock:
            self.down += n
            self._dirty = True

    def flush(self):
        if not self.path:
            return
        with self._lock:
            payload = {"up": self.up, "down": self.down, "total": self.up + self.down,
                       "pid": os.getpid()}
            self._dirty = False
        tmp = f"{self.path}.tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(payload, fh)
            os.replace(tmp, self.path)
        except OSError:
            pass

    def _flush_loop(self):
        while True:
            time.sleep(2)
            if self._dirty:
                self.flush()


METER = Meter()


class ProxyForwarder:
    """
    A local proxy server that forwards requests to an authenticated upstream proxy.
    """

    def __init__(self, local_port: int, upstream_host: str, upstream_port: int,
                 upstream_user: str = None, upstream_pass: str = None):
        self.local_port = local_port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.upstream_user = upstream_user
        self.upstream_pass = upstream_pass
        self.running = False
        self.server_socket = None

        # Build Proxy-Authorization header if credentials provided
        if upstream_user or upstream_pass:
            auth_str = f"{upstream_user}:{upstream_pass}"
            auth_b64 = base64.b64encode(auth_str.encode()).decode()
            self.proxy_auth_header = f"Proxy-Authorization: Basic {auth_b64}\r\n"
        else:
            self.proxy_auth_header = ""

    def start(self):
        """Start the proxy server."""
        self.running = True
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('127.0.0.1', self.local_port))
        self.server_socket.listen(100)

        # Get the actual port if 0 was specified
        actual_port = self.server_socket.getsockname()[1]
        print(f"READY:{actual_port}", file=sys.stderr, flush=True)

        while self.running:
            try:
                self.server_socket.settimeout(1.0)
                try:
                    client_socket, client_addr = self.server_socket.accept()
                except socket.timeout:
                    continue

                # Handle each connection in a thread
                thread = threading.Thread(target=self._handle_client, args=(client_socket,))
                thread.daemon = True
                thread.start()

            except Exception as e:
                if self.running:
                    print(f"Error accepting connection: {e}", file=sys.stderr)

    def stop(self):
        """Stop the proxy server."""
        self.running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except OSError:
                pass

    def _handle_client(self, client_socket: socket.socket):
        """Handle a client connection by forwarding to upstream proxy."""
        upstream_socket = None
        try:
            # Read the initial request from client
            request_data = b""
            while True:
                chunk = client_socket.recv(4096)
                if not chunk:
                    return
                request_data += chunk
                if b"\r\n\r\n" in request_data:
                    break

            # Parse the request to check if it's CONNECT (HTTPS) or regular HTTP
            first_line = request_data.split(b"\r\n")[0].decode("utf-8", errors="ignore")
            parts = first_line.split(" ")

            if len(parts) < 2:
                return

            method = parts[0]
            target = parts[1]

            # Connect to upstream proxy
            upstream_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            upstream_socket.settimeout(30)
            upstream_socket.connect((self.upstream_host, self.upstream_port))

            if method == "CONNECT":
                # HTTPS tunnel - send CONNECT to upstream with auth
                connect_request = f"CONNECT {target} HTTP/1.1\r\n"
                connect_request += f"Host: {target}\r\n"
                connect_request += self.proxy_auth_header
                connect_request += "\r\n"

                upstream_socket.sendall(connect_request.encode())

                # Read response from upstream
                response = b""
                while b"\r\n\r\n" not in response:
                    chunk = upstream_socket.recv(4096)
                    if not chunk:
                        break
                    response += chunk

                # Check if successful
                first_resp_line = response.split(b"\r\n")[0].decode("utf-8", errors="ignore")
                if "200" in first_resp_line:
                    # Tunnel established - tell client
                    client_socket.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")

                    # Now just relay data both ways
                    METER.add_up(len(connect_request))
                    METER.add_down(len(response))
                    self._relay_data(client_socket, upstream_socket)
                elif "407" in first_resp_line:
                    # Never forward proxy-auth challenges back to Chrome; that triggers
                    # an interactive username/password popup and stalls headless scans.
                    client_socket.sendall(
                        b"HTTP/1.1 502 Bad Gateway\r\n"
                        b"Connection: close\r\n"
                        b"Content-Length: 0\r\n\r\n"
                    )
                else:
                    # Forward the error response
                    client_socket.sendall(response)

            else:
                # Regular HTTP request - inject auth header and forward
                # Split headers from body
                header_end = request_data.find(b"\r\n\r\n")
                headers_raw = request_data[:header_end]
                body = request_data[header_end + 4:]

                # Parse and rebuild headers with auth
                header_lines = headers_raw.split(b"\r\n")
                new_headers = [header_lines[0]]  # Keep first line (request line)

                for line in header_lines[1:]:
                    # Skip any existing Proxy-Authorization
                    if line.lower().startswith(b"proxy-authorization:"):
                        continue
                    new_headers.append(line)

                # Add our auth header
                if self.proxy_auth_header:
                    new_headers.append(self.proxy_auth_header.strip().encode())

                # Rebuild request
                modified_request = b"\r\n".join(new_headers) + b"\r\n\r\n" + body

                # Send to upstream
                upstream_socket.sendall(modified_request)
                METER.add_up(len(modified_request))

                # Relay response back
                self._relay_data(client_socket, upstream_socket)

        except Exception:
            pass  # Silently handle connection errors
        finally:
            try:
                client_socket.close()
            except OSError:
                pass
            if upstream_socket:
                try:
                    upstream_socket.close()
                except OSError:
                    pass

    def _relay_data(self, client_socket: socket.socket, upstream_socket: socket.socket):
        """Relay data between client and upstream, metering what crosses upstream."""
        sock1, sock2 = client_socket, upstream_socket
        sockets = [sock1, sock2]
        try:
            while True:
                readable, _, exceptional = select.select(sockets, [], sockets, 60)

                if exceptional:
                    break

                if not readable:
                    break  # Timeout

                for sock in readable:
                    try:
                        data = sock.recv(8192)
                        if not data:
                            return  # Connection closed

                        # Forward to other socket
                        other = sock2 if sock == sock1 else sock1
                        other.sendall(data)
                        if sock is upstream_socket:
                            METER.add_down(len(data))
                        else:
                            METER.add_up(len(data))
                    except (OSError, ConnectionError):
                        return
        except (OSError, ConnectionError):
            pass


def main():
    parser = argparse.ArgumentParser(description="Local proxy forwarder with upstream auth")
    parser.add_argument("--port", type=int, default=0, help="Local port (0=auto)")
    parser.add_argument("--upstream", required=True, help="Upstream proxy URL (http://user:pass@host:port)")
    parser.add_argument("--usage-file", default=None,
                        help="Write a JSON byte tally here (metered proxy bandwidth)")
    args = parser.parse_args()

    global METER
    if args.usage_file:
        METER = Meter(args.usage_file)

    # Parse upstream URL
    parsed = urlparse(args.upstream)
    upstream_host = parsed.hostname
    upstream_port = parsed.port or 80
    upstream_user = unquote(parsed.username or "")
    upstream_pass = unquote(parsed.password or "")

    if not upstream_host:
        print("ERROR: Invalid upstream proxy URL", file=sys.stderr)
        sys.exit(1)

    forwarder = ProxyForwarder(
        local_port=args.port,
        upstream_host=upstream_host,
        upstream_port=upstream_port,
        upstream_user=upstream_user,
        upstream_pass=upstream_pass,
    )

    try:
        forwarder.start()
    except KeyboardInterrupt:
        forwarder.stop()


if __name__ == "__main__":
    main()
