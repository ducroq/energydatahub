# EDH collection on sadalsuud

Install or update, on sadalsuud, after the change is on `main`:

```bash
cd ~/local_dev/edh-collector && git fetch && git reset --hard origin/main   # the collector's own clone
install -d ~/.local/share/edh-collector/bin
install -m 700 scripts/run_collection.sh scripts/collection_alert.sh ~/.local/share/edh-collector/bin/
sudo install -m 644 scripts/systemd/edh-collect* /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now edh-collect.timer   # also runs it at once, if today's slot is open
```

- **Keys**: `~/.config/edh-collector/env`, mode 600. `NETLIFY_BUILD_HOOK` there is optional.
- **Status**: `cat ~/.local/state/edh-collector/last_status`. `collect.log` beside it holds API keys: never share it.
- **Run now**: `sudo systemctl start edh-collect`. Without publishing: `~/.local/share/edh-collector/bin/run_collection.sh --no-publish`.
- **After a drift block is fixed**: delete `~/.local/state/edh-collector/blocked`, then run now.
- **Stop**: `sudo systemctl disable --now edh-collect.timer`.

## The check on situla

`edh-watch.timer` (a user unit) runs `scripts/watch_collection.sh` at 06:15 Dutch time and mails if last evening's slot is missing or short. Install, on situla, from a checkout of `main`:

```bash
install -D -m 700 scripts/watch_collection.sh ~/.local/share/edh-watch/watch_collection.sh
install -D -m 644 -t ~/.config/systemd/user scripts/systemd/situla/edh-watch.*
systemctl --user daemon-reload && systemctl --user enable --now edh-watch.timer
```
