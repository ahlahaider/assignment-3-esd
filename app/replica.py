# replica.py
# works out which replica (A, B or C) this container is.
#
# docker compose scaling (deploy.replicas: 3) starts three identical containers
# from one service, so they all get the same environment variables. compose
# names them a3-app-1, a3-app-2, a3-app-3, and docker's built-in dns knows
# those names. so each container looks up a3-app-1, a3-app-2, ... and checks
# which name points to its OWN ip address: number 1 -> A, 2 -> B, 3 -> C.
#
# REPLICA_ID can still be set by hand (for example when running outside docker).

import os
import socket

LETTERS = "ABCDEFGHIJ"
NAME_PREFIX = os.environ.get("REPLICA_NAME_PREFIX", "a3-app-")


def find_replica_id():
    if os.environ.get("REPLICA_ID"):
        return os.environ["REPLICA_ID"]
    my_ip = socket.gethostbyname(socket.gethostname())
    for number in range(1, len(LETTERS) + 1):
        try:
            if socket.gethostbyname(NAME_PREFIX + str(number)) == my_ip:
                return LETTERS[number - 1]
        except OSError:
            pass   # no container with that number
    return socket.gethostname()   # fallback: the container id, still unique


REPLICA_ID = find_replica_id()
