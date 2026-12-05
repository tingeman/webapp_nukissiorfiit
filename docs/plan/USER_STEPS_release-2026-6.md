# Your steps: deploy webapp_nuki 2026.6 (v3 page at /app/nuki/v3/, cleanup)

Roadmap: R13 (v3, plan [archive/PLAN_v3-layout_COMPLETE.md](../archive/PLAN_v3-layout_COMPLETE.md)), R3, R9, R12
(cleanup, [archive/PLAN_cleanup_COMPLETE.md](../archive/PLAN_cleanup_COMPLETE.md)). Every command block starts with
a comment saying where it runs.

What changes in production: `/app/nuki/` stays the v2 page. `/app/nuki/v3/` is new: unlinked, with an
under-construction banner and `noindex`. Port, URL prefix, healthcheck and env variables are unchanged, so
dtu_sus_web_server changes only the pin in `releases.yml`. A stale `INFLUXDB_*` in the production env file is
ignored (settings ignore unknown keys).

**Order: deploy monitoring_db 2026.10.1 first** (its `docs/plan/USER_STEPS_release-2026-10-1.md`). v3 works
without it (it uses per-device `/raw` requests until roadmap R14), but the fix makes the API faster for every app.

## 1. Tag, build, publish and pin (orchestrator)

- [x] Done except publishing (2026-12-05: develop/main ff to b23c575, tag 2026.6, build_image.sh 438/438,
  pinned in dtu_sus_web_server 2a63b70; tarball_sha256 ed1649eff054dc9190d3eefbe308152547e6b3c2aac751675058645fe2f4f422)

The releases share was not reachable from the orchestrator's session, so the bundle is only in
dtu_sus_web_server `release-out/webapp_nuki/`. Nothing is pushed or deployed.

## 1b. Publish the bundle

- [ ] Done

```powershell
# PowerShell (workstation), with the share reachable
$src = 'C:\thin\02_Code\docker_projects\dtu_sus_web_server\release-out\webapp_nuki'
$dst = '\\ait-pdfs\Qdrev\SUS\Groups\Arctic_backup\SUS-PArcWeb01\releases\webapp_nuki'
Get-ChildItem $dst -Filter 'webapp_nuki-2026.6.*'      # must list nothing before the copy
robocopy $src $dst 'webapp_nuki-2026.6.*' /Z /XC /XN /XO
Get-ChildItem $dst -Filter 'webapp_nuki-2026.6.*' | Select-Object Name, Length
```

## 2. Push, check the bundle on the host, deploy

- [ ] Done

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git push origin develop/main 2026.6
cd C:\thin\02_Code\docker_projects\dtu_sus_web_server
git push github develop/main
```

```bash
# Server web01 (ssh tingeman@10.61.64.65): the hash must equal tarball_sha256 in step 1
sudo sha256sum /mnt/arctic_releases/webapp_nuki/webapp_nuki-2026.6.tar.gz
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

- [ ] Done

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
1. `https://arctic.sustain.dtu.dk/app/nuki/`: v2 as before (masts, Daily/Full, profile, download).
2. `https://arctic.sustain.dtu.dk/app/nuki/v3/`: the banner; NUKI-SIS-M6 with All loggers loads its tabs
   without picking a logger; borehole tab (time series, profile, trumpet), mast tab, Recording devices;
   Daily→Full is about as fast as v2; "Compare with…" adds the comparison row; the download works.

Then fast-forward webapp_nuki `main` to the deployed tag and push:

```powershell
# PowerShell (workstation)
cd C:\thin\02_Code\python_web_apps\webapp_nukissiorfiit
git switch main
git merge --ff-only 2026.6
git push origin main
git switch develop/main
```

Tell the orchestrator when it's done: it archives this file as `_COMPLETE` and updates the roadmap.
