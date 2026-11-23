# VM setup (Hetzner Cloud)

One VM serves two purposes:

1. **Now: development box.** Claude Code sessions run here as the unprivileged
   `claude` user. Compared with the Claude cloud environment, the box has
   normal GitHub API access, a persistent `apache/flink` mirror and persistent
   caches (good for fair use), and the Apache hosts are reachable.
2. **Later (phase 4): host for flink-pr-reviewer.** It runs under a separate
   service user that the `claude` user can't access.

Chosen server (2026-11-22): **CAX21** (Arm64 Ampere, 4 vCPU, 8 GB RAM, 80 GB
NVMe), **Helsinki**, **Ubuntu 26.04**. Price: €12.48 for the server plus €0.60
for IPv4 = €13.08/month incl. VAT, plus about 20% for backups.

## 1. Create the server (Hetzner console)

1. **Firewall** (Firewalls → Create): name it `watch-me-ai`.
   - Inbound: allow **TCP 22** and **ICMP** only. Add nothing else; the web
     app will later be reached through a Cloudflare Tunnel, which needs no
     inbound ports.
   - Optional: restrict TCP 22 to your own IP.
2. **Server** (Servers → Add server):
   - Location **Helsinki**, image **Ubuntu 26.04**, type **CAX21**
     (Arm64), networking **IPv4 + IPv6**. Keep IPv4: GitHub has historically
     been reachable only over IPv4.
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
- Expiration: 90 days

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
