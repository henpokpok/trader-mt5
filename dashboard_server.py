import http.server
import socketserver
import os
import json
import urllib.parse
import time

PORT = 8501
DIRECTORY = "dashboard_app"
STATE_FILE = "shared_state.json"

class DashboardRequestHandler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        # Override the directory parameter for Python 3.7+ compatibility
        super().__init__(*args, directory=DIRECTORY, **kwargs)

    def do_GET(self):
        # Parse the URL path
        parsed_url = urllib.parse.urlparse(self.path)
        path = parsed_url.path

        if path == "/api/state":
            self.serve_state_api()
        else:
            # Fallback to serving static files from the dashboard_app directory
            super().do_GET()

    def serve_state_api(self):
        if not os.path.exists(STATE_FILE):
            self.send_error(404, "State file not found. Ensure trading harness is running.")
            return

        try:
            # Try to read the shared state file
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                content = f.read()
            
            # Send success headers
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(content.encode("utf-8"))
        except PermissionError:
            # Atomic swap might be happening in main.py, retry briefly
            self.send_error(503, "State file locked. Try again.")
        except Exception as e:
            self.send_error(500, f"Error reading state: {str(e)}")

    def log_message(self, format, *args):
        # Suppress noisy GET requests for API state polling to keep the console clean
        if len(args) > 0 and "GET /api/state" in str(args[0]):
            return
        super().log_message(format, *args)

def run():
    global PORT
    # Make sure the dashboard_app directory exists
    if not os.path.exists(DIRECTORY):
        os.makedirs(DIRECTORY)

    # Allow address reuse to avoid port blockages on restart
    socketserver.TCPServer.allow_reuse_address = True
    
    max_retries = 3
    retry_delay = 1
    httpd = None
    
    # Try port 8501 first, then fallback to 8502, 8503, etc., if blocked
    for port_offset in range(10):
        target_port = 8501 + port_offset
        success = False
        for attempt in range(max_retries):
            try:
                httpd = socketserver.TCPServer(("", target_port), DashboardRequestHandler)
                PORT = target_port
                success = True
                break
            except OSError:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    break
        if success:
            break
                
    if not httpd:
        raise OSError("Could not bind to any port starting from 8501")
        
    with httpd:
        print("==================================================")
        print(f"[*] Antigravity MT5 Trading Dashboard Server started")
        print(f"[*] Local URL: http://localhost:{PORT}")
        print(f"[*] Serving assets from: {os.path.abspath(DIRECTORY)}")
        print("==================================================")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\nShutting down dashboard server...")

if __name__ == "__main__":
    run()
