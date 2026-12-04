#!/usr/bin/env bash
# Installs Docker on a fresh Ubuntu VM. Run once:  bash scripts/setup_vm.sh
set -e
sudo apt-get update
sudo apt-get install -y ca-certificates curl git
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker "$USER"
echo "Docker installed. Log out and back in (exit, then ssh again) before running docker compose."
