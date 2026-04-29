import argparse
import os

import uvicorn

from shared import SOCKET_PATH
from orchestratord.routes import app


def main():
    parser = argparse.ArgumentParser(prog="orchestratord")
    parser.add_argument("--socket", default=SOCKET_PATH,
                        help=f"Unix socket path (default: {SOCKET_PATH})")
    args = parser.parse_args()

    try:
        os.unlink(args.socket)
    except FileNotFoundError:
        pass

    uvicorn.run(app, uds=args.socket, log_level="warning")


if __name__ == "__main__":
    main()
