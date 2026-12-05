# Your steps: release 2026.5 (v2 page at /app/nuki/, new station identifiers)

Plan: [PLAN_v2-switchover_COMPLETE.md](PLAN_v2-switchover_COMPLETE.md), status: [STATUS_v2-switchover_COMPLETE.md](STATUS_v2-switchover_COMPLETE.md).
Every command block starts with a comment saying where it runs. Tick a box when its step is done.

## 1. Answer the open questions and approve the merge

- [x] Done (2026-12-04: labels and badge as they are, A1-A5 accepted, merge approved)

Read **Open questions** in the status file (visible "Mast" texts, the "In development" badge, old open tabs,
the plan's assumptions A1-A5). Then tell the orchestrator: your answers, and whether it may fast-forward
`agent-v2-switchover` into `develop/main`. Changes from your answers are made on the branch first.

## 2. Tag, build, publish and pin (orchestrator, on your go-ahead)

- [x] Done (2026-12-04: develop/main ff to 2c91a91, tag 2026.5, build_image.sh 266/266, published, pinned in dtu_sus_web_server 00b09d6; tarball_sha256 8f7ddd4f358d7925c81acb75614c7c3e3cc272d7f6175c26d13cb929ef8db62b)

The orchestrator fast-forwards `develop/main`, runs the full suite on it, tags `2026.5`, builds the release
bundle with dtu_sus_web_server `scripts/build_image.sh` (which runs `tests/run.sh` on the image again),
copies it to the releases share (`robocopy /Z` to a `.partial` name, then rename) and commits the new
`version` and `tarball_sha256` in dtu_sus_web_server `ansible/vars/releases.yml`. It then gives you the
expected sha256 for step 3. Nothing is pushed or deployed.

## 3. Push, check the bundle on the host, deploy

- [x] Done (2026-12-04: pushed, hash OK on web01, deployed)

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git push origin develop/main 2026.5
cd C:\thin\02_Code\docker_projects\dtu_sus_web_server
git push github develop/main
```

```bash
# Server web01 (ssh tingeman@10.61.64.65): the hash must equal the one the orchestrator gave you
sudo sha256sum /mnt/arctic_releases/webapp_nuki/webapp_nuki-2026.5.tar.gz
```

```bash
# WSL (workstation), in the dtu_sus_web_server repository, on develop/main with no uncommitted changes
cd /mnt/c/thin/02_Code/docker_projects/dtu_sus_web_server/ansible
ansible-playbook -kK -i hosts playbook_install_webapp_nuki.yml -v --ask-vault-pass
```

Expect `failed=0`; the playbook's own checks include the healthcheck on `/app/nuki/`.

Rollback: put the previous `version` and `tarball_sha256` (2026.4.2) back in `releases.yml` and run the
playbook again (nuki has no database).

## 4. Checks

- [x] Done (2026-12-04: curl 200/301/301/200 with relative Location, all browser checks OK; `main` fast-forwarded to 2026.5 and pushed)

In a browser:
1. `https://arctic.sustain.dtu.dk/app/nuki/`: the page lists the masts as `NUKI-SIS-M6`, `-M7`, `-M9`,
   `-M12`, `-M13` (sorted by number), Mast 9 shows the logger change on 2026-09-19 (previous logger left,
   new right), the Daily/Full switch, the profile and the download work. No link to a "classic page".
2. `https://arctic.sustain.dtu.dk/app/nuki/v2/` ends up at `/app/nuki/`.
3. The V0.1 note links to `/app/nuki/v0p1-review/` and its three tabs draw;
   `https://arctic.sustain.dtu.dk/app/nuki/v2/v0p1-review/` ends up there too.

```bash
# Workstation (inside DTU or VPN), Git Bash or WSL
curl -sI https://arctic.sustain.dtu.dk/app/nuki/v2/ | grep -i -E '^HTTP|^location'
curl -sI https://arctic.sustain.dtu.dk/app/nuki/v2/v0p1-review/ | grep -i -E '^HTTP|^location'
curl -s -o /dev/null -w '%{http_code}\n' https://arctic.sustain.dtu.dk/app/nuki/
echo checks done
```

Expect `301` with `location: /app/nuki/`, `301` with `location: /app/nuki/v0p1-review/`, and `200`.

Then fast-forward webapp_nuki `main` to the deployed tag and push:

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git switch main
git merge --ff-only 2026.5
git push origin main
git switch develop/main
```

## 5. No client sends an old identifier (the day after the deploy)

- [x] Not needed (2026-12-05): the owner cancelled the alias removal (monitoring_db runbook step 7.2); the aliases stay permanently. Kept for reference.

This unblocks the removal of the identifier aliases in monitoring_db (its runbook step 7.2). The current
JSON log on data02 holds only today's requests, so run this the day after the deploy:

```bash
# Server data02 (ssh tingeman@192.38.87.126)
sudo grep -c -E 'station=(SIS2024|NUKI2026)' /srv/nginx/log/access.json
sudo grep -c 'station=NUKI-SIS-M' /srv/nginx/log/access.json
echo counted
```

Expect `0` for the first line, and a non-zero count for the second (nuki asks for its masts by the new
identifiers). Tell the orchestrator the two numbers; the alias removal is then a monitoring_db release of
its own.
