# Your steps: deploy webapp_nuki 2026.6.1 (v3 page with the trumpet card, banner, cleanup)

Roadmap: R13 (v3, [archive/PLAN_v3-layout_COMPLETE.md](PLAN_v3-layout_COMPLETE.md)), R16 (d) and the
trumpet card ([PLAN_v3-trumpet_COMPLETE.md](PLAN_v3-trumpet_COMPLETE.md)), R3, R9, R12 (cleanup,
[archive/PLAN_cleanup_COMPLETE.md](PLAN_cleanup_COMPLETE.md)). 2026.6.1 replaces 2026.6 (tagged and
built 2026-12-05, never published or deployed; the tag stays). Every command block starts with a comment saying
where it runs.

What changes in production: `/app/nuki/` stays the v2 page, now with an under-construction banner linking to
v3 ("Try the V3 layout"). `/app/nuki/v3/` is new: installation tabs, the trumpet card (year slider, year band
in the time series, means / extremes), Full window per installation; banner back to v2, `noindex`. Port, URL
prefix, healthcheck and env variables are unchanged, so dtu_sus_web_server changes only the pin in
`releases.yml`. A stale `INFLUXDB_*` in the production env file is ignored (settings ignore unknown keys).

**Order: deploy monitoring_db 2026.10.1 first** (its `docs/plan/USER_STEPS_release-2026-10-1.md`). Done
2026-12-10: deployed and checked, data02 patched to kernel 7.0.0-48-generic.

## 1. Tag, build, publish and pin (orchestrator)

- [x] Done 2026-12-09 except publishing: develop/main ff to `04a7d92`, tag `2026.6.1`, build_image.sh 515/515,
  pinned in dtu_sus_web_server `deecac0`.
  tarball_sha256 `e5a00bb67735ee4035b17a1bb9467c6f2f46866b9004efef38d4d337aee1cc0d`

Nothing is pushed or deployed.

## 1b. Publish the bundle

- [x] Done 2026-12-09 by the orchestrator (second try): the incomplete tarball deleted, the three files copied,
  the tarball's sha256 on the share checked (e5a00bb6…1cc0d). The commands below are kept for reference.

The orchestrator's copy to the share was stopped part way (the workstation ran low on memory): the share holds
the manifest and a tarball of full size but with the interruption time (23:26, not 22:50), so most likely
incomplete, and no `.sha256`. These are files of this unfinished copy, not of a published version: delete the
tarball, copy again, and check the hash on the share.

```powershell
# PowerShell (workstation), with the share reachable
$src = 'C:\thin\02_Code\docker_projects\dtu_sus_web_server\release-out\webapp_nuki'
$dst = '\\ait-pdfs\Qdrev\SUS\Groups\Arctic_backup\SUS-PArcWeb01\releases\webapp_nuki'
Get-ChildItem $dst -Filter 'webapp_nuki-2026.6.1.*' | Select-Object Name, Length, LastWriteTime
Remove-Item "$dst\webapp_nuki-2026.6.1.tar.gz"
robocopy $src $dst 'webapp_nuki-2026.6.1.*' /Z /XC /XN /XO
(Get-FileHash "$dst\webapp_nuki-2026.6.1.tar.gz" -Algorithm SHA256).Hash.ToLower()
# expected e5a00bb67735ee4035b17a1bb9467c6f2f46866b9004efef38d4d337aee1cc0d
```

Three files must be listed at the end (manifest, tarball, `.sha256`), and the hash must match.

## 1c. Patch web01, and reboot if needed

- [x] Done 2026-12-10, nothing to do: running kernel 6.8.0-155-generic = newest installed, no reboot pending,
  `0 upgraded, 0 newly installed`

data02 (Ubuntu 26.04) had a new kernel waiting (`linux-image-7.0.0-48`) that unattended-upgrades does not
install (new packages). web01 runs Ubuntu 24.04 LTS (kernel series 6.8.0-x): it may have a new 6.8 kernel
waiting in the same way. Patch before the deploy, so that the deploy's checks run on the
patched host. A reboot takes every web app on web01 down for a few minutes: pick a quiet moment. Note:
`-e reboot=true` reboots **unconditionally**, so run without it first and reboot only if the playbook says so.

a) See what is waiting (read-only):

```bash
# Server web01 (ssh tingeman@10.61.64.65)
uname -r
apt-get -s dist-upgrade 2>&1 | grep -i -E -A3 'phasing|kept back|NEW packages|will be REMOVED'
ls /var/run/reboot-required 2>/dev/null && cat /var/run/reboot-required.pkgs
```

If the simulation lists nothing and there is no `reboot-required`: skip to step 2.

b) Patch (no reboot):

```bash
# WSL (workstation), in the dtu_sus_web_server repository, on develop/main
cd /mnt/c/thin/02_Code/docker_projects/dtu_sus_web_server/ansible
ansible-playbook -kK -i hosts playbook_patch_host.yml
```

Expect `failed=0`. Read two lines of the output: "Report reboot status" (`Reboot required.` with the packages, or
`No reboot required.`) and "Report containers that are not running" (`All containers are running.`). If
`docker-ce` was upgraded, the Docker daemon restarted its containers: that line shows whether they all came back.

c) Only if it said `Reboot required.`:

```bash
# WSL (workstation), same directory
ansible-playbook -kK -i hosts playbook_patch_host.yml -e reboot=true
```

The upgrade part is a no-op now; the host reboots (up to 15 min allowed), then the playbook checks that every
CIFS mount in `/etc/fstab` (including `/mnt/arctic_releases`, used in step 2) is mounted and that every
container that ran before is running again. Expect `failed=0` and "Reboot complete. CIFS mounts: … Containers
running again: …". If it fails, it lists the missing containers: stop and tell the orchestrator.

d) Check:

```bash
# Server web01 (ssh tingeman@10.61.64.65)
uname -r                                     # the running kernel (24.04: 6.8.0-x-generic)
ls /boot/vmlinuz-* | sort -V | tail -1       # the newest installed: must be the running one
ls /var/run/reboot-required 2>/dev/null || echo "no reboot pending"
apt-get -s dist-upgrade 2>&1 | grep -E '^[0-9]+ upgraded'
```

```bash
# Workstation (inside DTU or VPN), Git Bash or WSL
curl -s -o /dev/null -w 'nuki %{http_code}\n' https://arctic.sustain.dtu.dk/app/nuki/
```

Expect the running kernel to be the newest installed, `no reboot pending`, `0 upgraded` (phased updates may
still show as not upgraded: fine) and `nuki 200` (still 2026.5). 2026-12-10, before patching: kernel
6.8.0-155-generic, no reboot pending.

## 2. Push, check the bundle on the host, deploy

- [ ] Done. 2026-12-10: hash on web01 checked (e5a00bb6…1cc0d). First playbook run: 2026.6.1 started and
  healthy, monitoring_db post-check passed, then `failed=1` at the post-check "InfluxDB health" (it read
  `settings.influxdb_url`, removed with the cleanup R3; a deploy-side change missed in the plan). The public
  checks of step 3 passed right after (v2 200, v3 200, 301, noindex 1). The check is removed in
  dtu_sus_web_server `13dd886`: push it and run the playbook again (it restarts the container: a few seconds
  of 503), expect `failed=0`.

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git push origin develop/main 2026.6 2026.6.1
cd C:\thin\02_Code\docker_projects\dtu_sus_web_server
git push github develop/main
```

```bash
# Server web01 (ssh tingeman@10.61.64.65): the hash must equal tarball_sha256 in step 1
sudo sha256sum /mnt/arctic_releases/webapp_nuki/webapp_nuki-2026.6.1.tar.gz
```

```bash
# WSL (workstation), in the dtu_sus_web_server repository, on develop/main with no uncommitted changes
cd /mnt/c/thin/02_Code/docker_projects/dtu_sus_web_server/ansible
ansible-playbook -kK -i hosts playbook_install_webapp_nuki.yml -v --ask-vault-pass
```

Expect `failed=0`; the playbook's own checks include the healthcheck on `/app/nuki/`.

Rollback: put 2026.5 back in `releases.yml` (version `2026.5`, tarball_sha256
`8f7ddd4f358d7925c81acb75614c7c3e3cc272d7f6175c26d13cb929ef8db62b`) and run the playbook again (nuki has no
database).

## 3. Checks

- [x] Done 2026-12-10: v2 200, v3 200, 301 to `/app/nuki/v3/`, noindex 1; browser checks passed. Remaining:
  the `main` fast-forward below (yours).

```bash
# Workstation (inside DTU or VPN), Git Bash or WSL
curl -s -o /dev/null -w 'v2 %{http_code}\n' https://arctic.sustain.dtu.dk/app/nuki/
curl -s -o /dev/null -w 'v3 %{http_code}\n' https://arctic.sustain.dtu.dk/app/nuki/v3/
curl -sI https://arctic.sustain.dtu.dk/app/nuki/v3 | grep -i -E '^HTTP|^location'
curl -s https://arctic.sustain.dtu.dk/app/nuki/v3/ | grep -c 'name="robots" content="noindex'
echo checks done
```

Expect `v2 200`, `v3 200`, `301` with `location: /app/nuki/v3/`, and `1`.

In a browser:
1. `https://arctic.sustain.dtu.dk/app/nuki/`: v2 as before (masts, Daily/Full, profile, download), with the
   banner and its "Try the V3 layout" link.
2. `https://arctic.sustain.dtu.dk/app/nuki/v3/`: the banner; NUKI-SIS-M6 with All loggers loads its tabs;
   borehole tab: time series with the grey year band, profile and trumpet side by side, year slider, Daily means
   / Daily extremes; mast tab; Recording devices; Daily→Full about as fast as v2; NUKI-SIS-M9, SIS2024-03 in
   Full shows its data on a one-year axis; "Compare with…"; the download works.

Then fast-forward webapp_nuki `main` to the deployed tag and push:

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git switch main
git merge --ff-only 2026.6.1
git push origin main
git switch develop/main
```

Tell the orchestrator when it's done: it archives the v3-trumpet plan and this file as `_COMPLETE` and updates
the roadmap.
