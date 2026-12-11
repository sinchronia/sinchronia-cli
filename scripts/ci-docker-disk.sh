#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Gives Docker a disk of its own on a CI runner, for the end-to-end test.
#
# Fluss stops accepting writes when the disk under its data is over 85% full
# (server.data-disk.write-limit-ratio). On a GitHub runner that disk is the
# runner's own, which starts about 80% full with tools this test never uses,
# so sinc's 4.7 GB of images push it over and no rows ever arrive.
#
# This mounts a fresh filesystem, backed by a sparse file, under Docker's and
# containerd's storage. Fluss then measures only what the test itself stores.
# Linux with systemd and sudo only; nothing to do on a laptop.
#
# It stops Docker and mounts an empty disk over its storage, so every image
# and container seems gone until a reboot. That is why the file is not
# executable and why it refuses to run outside GitHub Actions.
set -euo pipefail
if [ "${GITHUB_ACTIONS:-}" != true ]; then
  echo "ci-docker-disk.sh: This is for GitHub Actions runners only. It replaces Docker's storage. Nothing changed." >&2
  exit 1
fi
size="${1:-24G}"
image=/var/tmp/sinc-docker-disk.img
mount=/mnt/sinc-docker-disk

sudo systemctl stop docker.socket docker containerd
sudo truncate -s "$size" "$image"            # sparse: takes space only as Docker writes
sudo mkfs.ext4 -q -F "$image"
sudo mkdir -p "$mount"
sudo mount -o loop "$image" "$mount"
for dir in docker containerd; do
  sudo mkdir -p "$mount/$dir" "/var/lib/$dir"
  sudo mount --bind "$mount/$dir" "/var/lib/$dir"
done
sudo systemctl start containerd docker
docker info --format 'Docker storage: {{.DockerRootDir}} ({{.Driver}})'
df -h "$mount" | tail -n 1
