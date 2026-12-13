#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${CLOUDREVE_DOLPHIN_BUILD_DIR:-$ROOT/target/dolphin-plugin}"
PREFIX="${CLOUDREVE_DOLPHIN_PREFIX:-$HOME/.local}"

cmake -S "$ROOT/linux/dolphin" -B "$BUILD_DIR" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DKDE_INSTALL_USE_QT_SYS_PATHS=OFF
cmake --build "$BUILD_DIR" --parallel
cmake --install "$BUILD_DIR"

SERVICE_DIR="$HOME/.config/systemd/user"
mkdir -p "$SERVICE_DIR"
sed "s|@PLUGIN_PATH@|$PREFIX/lib/plugins|g" \
    "$ROOT/linux/dolphin/cloudreve-dolphin-plugin.service.in" \
    > "$SERVICE_DIR/cloudreve-dolphin-plugin.service"
systemctl --user daemon-reload
systemctl --user enable --now cloudreve-dolphin-plugin.service

printf 'Dolphin plugins installed under %s. Restart Dolphin to load them.\n' "$PREFIX"
