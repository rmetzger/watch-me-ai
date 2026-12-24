# VM setup (Hetzner Cloud)

One VM serves two purposes:

1. **Now: development box.** Claude Code sessions run here as the unprivileged
   `claude` user. Compared with the Claude cloud environment, the box has
   normal GitHub API access, a persistent `apache/flink` mirror and persistent
   caches (good for fair use), and the Apache hosts are reachable.
2. **Host for flink-pr-reviewer** (section 6): the review website and the
   worker run as user services of the `claude` user. Later they may move to
   a separate service user that the `claude` user can't access.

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

## 6. Review service: website, submit form and worker

Two processes run as systemd user services of the `claude` user:

- `flink-reviewer web`: the website on `127.0.0.1:8080` (reviews, queue,
  submit form). It never calls a model, and calls GitHub only to sign people
  in.
- `flink-reviewer worker`: takes queued PRs one at a time, fetches them,
  reviews them with Claude Code, and stores the results.

They run from a **separate production checkout** (`~/reviewer`, on `main`),
so development sessions in `~/watch-me-ai` can switch branches without
touching the running service. Their data lives in `~/reviewer-data`, outside
the checkout, so `git pull` never conflicts with what the worker writes.

### 6.1 Production checkout and data

As `claude`:

```bash
git clone https://github.com/rmetzger/watch-me-ai.git ~/reviewer
```

```bash
mkdir -p ~/reviewer-data/cache && cp -a ~/watch-me-ai/flink-pr-reviewer/{data,reviews,runs} ~/reviewer-data/
```

Reuse the existing Flink mirror instead of cloning 500 MB from GitHub again
(a local clone, no network). Skip this if `~/watch-me-ai/flink-pr-reviewer/.cache/flink.git`
doesn't exist; the worker then clones on its first job.

```bash
git clone --quiet --bare ~/watch-me-ai/flink-pr-reviewer/.cache/flink.git ~/reviewer-data/cache/flink.git
```

```bash
cp ~/reviewer/flink-pr-reviewer/deploy/vm/local.toml.example ~/reviewer/flink-pr-reviewer/config/local.toml
```

### 6.2 Cloudflare and GitHub sign-in

1. **Tunnel route** (your tunnel → *Add published application*): subdomain
   `reviews`, domain `rmetzger.de`, path empty, **Service URL
   `http://localhost:8080`**. Plain HTTP is right: TLS ends at Cloudflare,
   and the app only listens on localhost.
2. **Always Use HTTPS** (the `rmetzger.de` zone → SSL/TLS → Edge
   Certificates): turn it on. The session cookie is only sent over HTTPS, so
   on `http://` you would look signed out.
3. **GitHub OAuth app** ([github.com/settings/applications/new](https://github.com/settings/applications/new)):
   - Homepage URL `https://reviews.rmetzger.de`
   - Authorization callback URL `https://reviews.rmetzger.de/auth/github/callback`
   - After saving, copy the **Client ID** and generate a **client secret**.

Only the submit form needs a sign-in; everything else stays readable. The app
asks GitHub for no permissions, only for who signed in, and lets the accounts
in `github_users` submit. If the client ID, the secret or the list is missing,
the submit form refuses (it fails closed).

**Alternative: Cloudflare Access** (`submit_auth = "cloudflare-access"`). Don't
combine the two: with an Access application on `/submit`, people would have to
sign in twice.

1. **Access application for the submit form** (Zero Trust → Access →
   Applications → Add an application → Self-hosted):
   - Public hostname `reviews.rmetzger.de`, **path `submit`**.
   - Policy: action *Allow*, include *Emails* with your address.
   - After saving, copy the **Application Audience (AUD) Tag** (application →
     Overview / Basic information).
   - Copy your **team domain** (`<team>.cloudflareaccess.com`, shown under
     Settings in the Zero Trust dashboard).
2. Optional: a second Access application for the whole hostname keeps the
   reviews private too, until the community has seen them. Its policy decides
   who can read; only the `/submit` application's AUD goes into the config.

The app checks the Access token itself (signature, audience, issuer, expiry).
Without a configured team domain and AUD, or without a valid token, the submit
form refuses.

### 6.3 Configure

Edit `~/reviewer/flink-pr-reviewer/config/local.toml`: set
`submit_auth = "github"`, `github_client_id` and `github_users` under `[web]`
(for Cloudflare Access: `access_team_domain` and `access_audiences`, optionally
`submitters`). The file is git-ignored; don't commit it.

Put the client secret into a file only `claude` can read. The command prompts
for it, so it stays out of the shell history:

```bash
mkdir -p ~/.config/flink-reviewer && (umask 077; read -rsp "Client secret: " s && printf 'FLINK_REVIEWER_GITHUB_CLIENT_SECRET=%s\n' "$s" > ~/.config/flink-reviewer/web.env)
```

On a server that already runs the services, pull `main`, then do the copy,
`daemon-reload` and restart from 6.4 and 6.5: the web unit now reads that file.
Rotating the secret signs everybody out.

The worker uses the Claude Code login of the `claude` user (section 3) and
the GitHub token from `gh auth token` (or `GITHUB_TOKEN`). The review agent
itself gets neither: Claude Code runs it in restricted mode with read-only
tools confined to the PR checkout.

### 6.4 Start the services

The first version of the website (`flink-reviewer site serve`) may still be
running from the development checkout. Stop it, because the new website needs
port 8080. (The `[f]` keeps the pattern from matching the shell that runs it,
for example when an agent runs it with `bash -c`.)

```bash
pkill -f "[f]link-reviewer site serve"; rm -rf ~/watch-me-ai/flink-pr-reviewer/site
```

As `ops`, once, allow the `claude` user's services to run without a login
session. Without this, `claude` has no systemd user manager (`systemctl --user`
fails with "Failed to connect to user scope bus"):

```bash
sudo loginctl enable-linger claude
```

Then, as `claude`. Sessions without a login (Remote Control, `su`) first need
the runtime directory:

```bash
export XDG_RUNTIME_DIR=/run/user/$(id -u)
```

```bash
mkdir -p ~/.config/systemd/user && cp ~/reviewer/flink-pr-reviewer/deploy/vm/reviewer-{web,worker}.service ~/.config/systemd/user/
```

```bash
systemctl --user daemon-reload && systemctl --user enable --now reviewer-web reviewer-worker
```

Check it (expect `ok`, then the worker state):

```bash
curl -s http://127.0.0.1:8080/healthz
```

```bash
cd ~/reviewer/flink-pr-reviewer && uv run flink-reviewer queue
```

Then open `https://reviews.rmetzger.de/submit`, sign in, and
queue a PR.

**Without systemd (interim).** Until lingering is enabled, the two processes
can run detached, with a clean environment like systemd's. They don't restart
after a crash or a reboot. Logs go to `~/reviewer-data/logs/`.

```bash
cd ~/reviewer/flink-pr-reviewer && for svc in web worker; do env -i HOME=$HOME USER=$USER LANG=C.UTF-8 PATH=$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin setsid nohup $HOME/.local/bin/uv run --frozen flink-reviewer $svc >> $HOME/reviewer-data/logs/$svc.log 2>&1 < /dev/null & done
```

Stop them before switching to the systemd services:

```bash
pkill -f "[f]link-reviewer (web|worker)$"
```

### 6.5 Operating

- **Deploy a new version** after a PR is merged (a review that is running is
  queued again and restarts):

  ```bash
  git -C ~/reviewer pull --ff-only && systemctl --user restart reviewer-web reviewer-worker
  ```

- **Logs:** `journalctl --user -u reviewer-worker -f` (and `reviewer-web`).
- **Queue with error details:** `uv run flink-reviewer queue` in
  `~/reviewer/flink-pr-reviewer`. `uv run flink-reviewer submit <pr>` queues
  from the shell.
- **Stop reviewing** (kill switch): `systemctl --user stop reviewer-worker`.
  Submissions still queue up; nothing runs until it starts again.
- **Limits:** `[budget]` (reviews per day and month; the worker pauses when
  they're used up) and `[web] max_queued`, in `config/local.toml`.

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
