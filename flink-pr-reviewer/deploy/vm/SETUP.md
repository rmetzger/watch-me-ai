# VM setup (Hetzner Cloud)

One VM serves two purposes:

1. **Now: development box.** Claude Code sessions run here as the unprivileged
   `claude` user. Compared with the Claude cloud environment, the box has
   normal GitHub API access, a persistent `apache/flink` mirror and persistent
   caches (good for fair use), and the Apache hosts are reachable.
2. **Later (phase 4): host for flink-pr-reviewer.** It runs under a separate
   service user that the `claude` user can't access.

Running server (2026-11-23): small x86 type (2 vCPU, 4 GB RAM, 40 GB disk;
CX23 class), **Helsinki**, **Ubuntu 26.04**, IPv4 + IPv6, backups on. Any
x86 or Arm type with at least 4 GB RAM works with these instructions.

## 1. Create the server (Hetzner console)

1. **Firewall** (Firewalls → Create): name it `watch-me-ai`.
   - Inbound: allow **TCP 22** and **ICMP** only. Add nothing else; the web
     app will later be reached through a Cloudflare Tunnel, which needs no
     inbound ports.
   - Optional: restrict TCP 22 to your own IP.
2. **Server** (Servers → Add server):
   - Location **Helsinki**, image **Ubuntu 26.04**, type **CX23** or
     larger (x86 or Arm64), networking **IPv4 + IPv6**. **IPv4 is required:** GitHub
     (git, API and release downloads) can't be reached over IPv6. If the server
     already exists without IPv4, see "Troubleshooting" at the end.
   - **SSH key:** add and select your public key. Without one, Hetzner emails
     a root password, which we don't want.
   - **Firewall:** select `watch-me-ai`.
   - **Backups:** enable.
   - **Cloud config:** paste `cloud-init.yaml` from this folder, after
     replacing both `REPLACE_WITH_YOUR_PUBLIC_KEY` lines with your public key.
   - **Name:** `watch-me-ai-1`.

## 2. Check the bootstrap (about 3–5 minutes after creation)

```bash
ssh ops@<server-ip>
```

```bash
cloud-init status --wait
```

Expect `status: done`. Root login and password login are disabled. Logs are
in `/var/log/cloud-init-output.log`.

## 3. Set up the `claude` user

```bash
ssh claude@<server-ip>
```

**GitHub access.** Create a fine-grained personal access token on GitHub
(Settings → Developer settings → Fine-grained tokens):
- Repository access: **only `rmetzger/watch-me-ai`**
- Permissions: **Contents: read and write**, **Pull requests: read and write**
  (Metadata: read is added automatically)
- Expiration: 90 days. **Must be 366 days or less**: the ASF GitHub
  enterprise rejects fine-grained tokens with a longer (or no) lifetime when
  they read `apache/*` repos.

The same token can also read public repos such as `apache/flink` through the
API.

```bash
gh auth login
```

```bash
gh auth setup-git
```

```bash
git config --global user.name "<your name>"
```

```bash
git config --global user.email "<your email>"
```

```bash
git clone https://github.com/rmetzger/watch-me-ai.git
```

**Claude Code login** (opens a URL; finish the login on your laptop and paste
the code back):

```bash
cd ~/watch-me-ai && claude
```

Inside Claude Code, run `/login`, then exit.

## 4. Make the box reachable from the Claude app (Remote Control)

Run Remote Control inside tmux so it keeps running after you disconnect:

```bash
tmux new -s claude
```

```bash
cd ~/watch-me-ai && claude remote-control
```

Detach with `Ctrl-b d`. The folder now appears in the Claude Code app, and
sessions you start there run on the VM. Everything a new session needs is in
the repo (`CLAUDE.md`, `flink-pr-reviewer/docs/PLAN.md`).

## 5. Optional hardening

- Install Tailscale, SSH over the tailnet, then remove the TCP 22 rule from
  the Hetzner firewall, so no inbound ports remain.
- Reboot after kernel updates: `sudo reboot` as `ops` when
  `/var/run/reboot-required` exists.

## 6. Review website (phase 3)

`flink-reviewer site serve` builds the static site from `reviews/` and serves
it on `127.0.0.1:8080` only (no scripts, strict security headers, no directory
listings). The Cloudflare Tunnel is the only public entry point: point its
public hostname at `http://localhost:8080`. The site is rebuilt automatically
after every `flink-reviewer review` run.

To keep it running across reboots, as `ops` allow the `claude` user's services
to run without a login session:

```bash
sudo loginctl enable-linger claude
```

Then, as `claude`:

```bash
mkdir -p ~/.config/systemd/user && cp ~/watch-me-ai/flink-pr-reviewer/deploy/vm/review-site.service ~/.config/systemd/user/
```

```bash
systemctl --user daemon-reload && systemctl --user enable --now review-site
```

Check it:

```bash
curl -sI http://127.0.0.1:8080/ | head -1
```

## Troubleshooting

### Server created without IPv4 (`network is unreachable` when contacting GitHub)

GitHub can't be reached over IPv6, so an IPv6-only server can't use `gh`,
`git clone` from GitHub, or any installer that downloads from GitHub releases
(for example `uv`). Add a primary IPv4 address (about €0.60/month):

1. Power the server off. Hetzner only assigns primary IPs to stopped servers.
   As `ops`:

   ```bash
   sudo poweroff
   ```

2. In the Hetzner console open the server → **Networking** → **Primary IPv4**
   → create and assign a new IPv4 address in Helsinki. Alternatively use
   **Primary IPs** → **Create Primary IP**, then assign it to `watch-me-ai-1`.
3. Power the server on and log in as `ops`. Check that it has an IPv4 address:

   ```bash
   ip -4 -br addr
   ```

   Check that GitHub is reachable (expect `HTTP/2 200`):

   ```bash
   curl -4 -sI https://api.github.com | head -1
   ```

4. If `ip -4 -br addr` shows only `lo`, IPv4 DHCP isn't enabled. Find the
   interface name (usually `enp1s0` on Arm servers, `eth0` on x86):

   ```bash
   ip -br link
   ```

   Enable DHCP for IPv4 on it (replace `enp1s0` if the name differs):

   ```bash
   printf 'network:\n  version: 2\n  ethernets:\n    enp1s0:\n      dhcp4: true\n' | sudo tee /etc/netplan/60-ipv4.yaml
   ```

   ```bash
   sudo chmod 600 /etc/netplan/60-ipv4.yaml && sudo netplan apply
   ```

5. Tools that the bootstrap downloads from GitHub probably failed. Check the
   bootstrap log:

   ```bash
   grep -iE 'error|fail' /var/log/cloud-init-output.log
   ```

   Then, as `claude`, check that `uv` and `claude` are both listed:

   ```bash
   ls ~/.local/bin
   ```

   Re-run the installer for any tool that's missing:

   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   ```

   ```bash
   curl -fsSL https://claude.ai/install.sh | bash
   ```

### `gh auth login` mentions the scopes `repo` and `read:org`

That message is about classic tokens. A fine-grained token (section 3) works
without those scopes, so ignore the hint.
