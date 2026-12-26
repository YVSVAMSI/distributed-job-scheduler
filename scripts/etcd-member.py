"""Shared single-member loopback fixture for live transfers and benchmark runs."""
import os
import sys

data, client, peer = sys.argv[1:]
os.execvp("etcd", ["etcd", "--data-dir", data, "--listen-client-urls", client,
                   "--advertise-client-urls", client, "--listen-peer-urls", peer,
                   "--initial-advertise-peer-urls", peer,
                   "--initial-cluster", "default=" + peer])
