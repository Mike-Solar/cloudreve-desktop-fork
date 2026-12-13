# Cloudreve Desktop

![Hero Image](docs/hero.png)

A cross-platform desktop client for [Cloudreve](https://github.com/cloudreve/Cloudreve) cloud storage, built with Tauri and React. Provides native on-demand file synchronization via the **Windows Cloud Files API (CFAPI)** on Windows, **Apple File Provider** on macOS, and **FUSE** on Linux.

## Download

| Platform | System Requirements | Download |
|---|---|---|
| **Windows** | Windows 10 1903 (build 18362) or later (x64 / ARM64) |   <a href="https://apps.microsoft.com/store/detail/9p3gh5rnnzfd"> <img src="https://get.microsoft.com/images/en-us%20dark.svg" width="180"/></a> |
| **macOS** | macOS 13.0 (Ventura) or later (Apple Silicon / Intel) | [GitHub Releases](https://github.com/cloudreve/desktop/releases) |


## Features

- **Real-time bidirectional sync** powered by Cloudreve SSE events
- **On-demand file hydration & eviction** — browse your entire cloud drive locally while downloading files only when opened
- **Native Explorer & Finder integration**
  - **Windows Explorer**: context menus, cloud thumbnails, and custom sync states
  - **macOS Finder**: state badges (shared, no access, conflict), scoped manual sync actions, View online, conflict resolution, and native menu-bar popover
- **Multi-provider uploads** aligned with Cloudreve server (local, S3, OneDrive, Qiniu, Upyun, and encrypted storage)
- **System tray / menu bar app** with upload progress and multi-drive management
- **Linux filesystem integration** through a user-mounted FUSE filesystem with on-demand downloads and buffered uploads

## Building from Source

### Windows

#### Prerequisites

- **Windows 10/11** with [Developer Mode enabled](https://learn.microsoft.com/en-us/windows/apps/get-started/enable-your-device-for-development) (`Settings → Privacy & security → For developers → Developer Mode`)
- **Rust** toolchain ([rustup](https://rustup.rs/)), with targets `x86_64-pc-windows-msvc` / `aarch64-pc-windows-msvc`
- **Node.js** 18+ and **Yarn**
- **Windows SDK** (for MSIX packaging)

#### Development & Build

```powershell
# Install frontend dependencies
cd ui
yarn install
cd ..

# Development mode with hot reload
cargo tauri dev

# Release binary (target/release/cloudreve-desktop.exe)
cargo tauri build
```

#### MSIX Registration & Packaging

Basic `cargo tauri dev/build` produces only the standalone binary. To test Windows Explorer shell integration (context menus, thumbnails, cloud file states), register as an MSIX package:

```powershell
# Build and register for local development
.\dev-install.ps1

# Unregister development package
Get-AppxPackage *Cloudreve* | Remove-AppxPackage

# Build distribution MSIX packages (x64, arm64, and bundle) into dist/
.\build-msix.ps1
.\build-msix.ps1 -Arch x64
.\build-msix.ps1 -Arch arm64
```

### macOS

#### Prerequisites

- **macOS 13.0+** with Xcode (or Apple Command Line Tools for unsigned builds)
- **Rust** 1.89+ (`rustup target add aarch64-apple-darwin x86_64-apple-darwin` for Intel / Universal builds)
- **Node.js** 18+, **Yarn**, and **Tauri CLI 2.11+** (`cargo install tauri-cli --version '^2.11'`)

#### Build & Packaging

Plain `cargo tauri dev` does not embed or sign the File Provider extension. Use `macos/build.sh` to build the complete `.app` bundle:

```bash
# Install frontend dependencies
yarn --cwd ui install

# Unsigned debug build (UI preview only; File Provider requires signing)
bash macos/build.sh --unsigned --debug

# Signed release build
export CLOUDREVE_SIGNING_IDENTITY="Developer ID Application: Example (TEAMID)"
export CLOUDREVE_TEAM_ID="TEAMID"
export CLOUDREVE_BUNDLE_ID="org.cloudreve.desktop"
export CLOUDREVE_APP_GROUP="TEAMID.org.cloudreve.desktop"
export CLOUDREVE_RUST_TARGET="universal-apple-darwin"   # or aarch64-apple-darwin / x86_64-apple-darwin
bash macos/build.sh
```

See [docs/macos.md](docs/macos.md) for local Xcode development signing, Intel / Universal cross-compilation, notarization, and GitHub Release DMG packaging.

### Linux

#### Prerequisites

- A Linux desktop with `/dev/fuse` and `fusermount3` available to the current user
- **Rust** 1.89+, **Node.js** 18+, **Yarn**, and **Tauri CLI** 2.11+
- Tauri's GTK/WebKit build dependencies and `fuse3`

On Debian or Ubuntu:

```bash
sudo apt install build-essential libssl-dev libgtk-3-dev libwebkit2gtk-4.1-dev \
  libayatana-appindicator3-dev librsvg2-dev fuse3
```

On Arch Linux:

```bash
sudo pacman -S --needed base-devel openssl gtk3 webkit2gtk-4.1 \
  libayatana-appindicator librsvg fuse3
```

#### Development & Build

```bash
yarn --cwd ui install
cargo tauri dev

# Build deb, rpm, and AppImage packages under target/release/bundle/
cargo tauri build
```

For AppImage builds on Arch Linux, point linuxdeploy at the distribution's GTK library directory:

```bash
LD_GTK_LIBRARY_PATH=/usr/lib cargo tauri build
```

Adding a drive mounts it at the selected empty directory; root privileges are not required. Local writes are buffered in per-handle temporary files and uploaded on flush or fsync. Closing the app, removing a drive, or reauthorizing it unmounts the filesystem. Nautilus-specific extensions are not currently included; Dolphin integration is described below.

On the first startup, or when no complete snapshot exists, the client subscribes to file events and builds the complete directory tree with concurrent recursive file/folder queries before exposing the mount. Later startups reuse the complete snapshot instead of rescanning every directory. SSE updates the persistent snapshot and invalidates FUSE/kernel caches immediately; reconnects reconcile the scanned tree so missed events do not leave stale or empty directories. Opening a directory reads the local snapshot and never implicitly starts a whole-tree reconciliation; the five-minute metadata/listing TTL is only a fallback for missed events. File contents use an on-disk cache keyed by remote content version, so cache hits do not contact the server. Local mutations invalidate metadata views immediately, while uploads still verify remote versions to prevent silent overwrites.

#### Dolphin integration

KF6 overlay and file-action plugins are included. They display cached/cloud/syncing/conflict/offline states and add Cloudreve actions for View online, Download to this device, Remove download, Sync now, and Open Cloudreve. The plugins communicate with the app through `/run/user/<uid>/cloudreve-desktop/shell.sock` and do not contact the server from Dolphin's UI thread.

Build and install them for the current user:

```bash
bash linux/install-dolphin.sh
source target/dolphin-plugin/prefix.sh
```

The build requires CMake, Extra CMake Modules, Qt 6, and KF6 KIO. The installer enables the `cloudreve-dolphin-plugin` systemd user service, which exports `QT_PLUGIN_PATH` and refreshes the KDE plugin cache on every login, so no manual environment setup is needed on later logins. Restart Dolphin after the first installation. Enable Cloudreve's own autostart separately in Settings to keep the shell socket available. Existing complete snapshots can be mounted while the server is unavailable; metadata and already cached content remain available, while uncached content returns a network-unreachable error.

Run the normal Linux provider tests, plus the opt-in real kernel mount test where `/dev/fuse` is available:

```bash
cargo test -p cloudreve-linux-provider
cargo test -p cloudreve-linux-provider mounts_and_reads_through_the_linux_kernel -- --ignored
```

## Project Structure

```
├── src-tauri/                    # Tauri desktop application shell
├── crates/
│   ├── cloudreve-sync/           # Core sync engine, uploader, and Windows CFAPI integration
│   ├── cloudreve-api/            # Cloudreve REST & SSE client
│   ├── cloudreve-file-provider/  # macOS File Provider backend and native host bridge
│   ├── cloudreve-linux-provider/ # Linux DriveManager and FUSE filesystem
│   └── win32_notif/              # Windows toast notifications
├── macos/                        # Swift File Provider extension, entitlements, and bundle script
├── ui/                           # React frontend (Vite + MUI)
├── package/                      # Windows MSIX packaging assets
├── dev-install.ps1               # Windows dev build + MSIX registration
└── build-msix.ps1                # Windows MSIX bundle builder
```

## License

[MIT](LICENSE)
