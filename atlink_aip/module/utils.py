import socket


def get_server_address(host):
    """
    Extract the port from the input host and return the server's non-loopback IPv4 address + port in the format <ip>:<port>.
    If no valid IP is found, return the original host string.

    Args:
        host (str): Host string in formats like "127.0.0.1:8080" or "localhost:8080"

    Returns:
        str: A string in format "<ip>:<port>" or the original host if no valid IP is found
    """
    # Extract port (if no port exists in host, return original host)
    if ':' not in host:
        return host
    port = host.split(':')[-1]

    try:
        # Get hostname and all IPv4 addresses associated with it
        hostname = socket.gethostname()
        addr_info = socket.getaddrinfo(hostname, None, socket.AF_INET)

        # Filter out loopback addresses (127.0.0.0/8 range)
        for addr in addr_info:
            ip = addr[4][0]  # Extract the IPv4 address string
            if ip.split('.')[0] != '127':  # Skip loopback addresses
                return f"{ip}:{port}"

        # No valid non-loopback IP found, return original host
        return host
    except:
        # Address lookup failed (network error, invalid config, etc.), return original host
        return host