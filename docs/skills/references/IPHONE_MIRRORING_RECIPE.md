# iPhone Mirroring Recipe (`phone_mirror` sources)

Use this recipe only for a source whose access mode is `phone_mirror`: the statements exist only in a phone app and no web, relay, or API path produces them. It is the last-resort mode. The data recipe is `finance_cli/data/tax/fetch_recipes.yaml` (technique `iphone_mirroring_files_icloud`); this page is the procedure.

Every step runs on the user's Mac against the macOS iPhone Mirroring app. The human has already unlocked the phone, started mirroring, and signed in to the app. This recipe never enters credentials, passcodes, or Apple ID details.

## Hard rules

- NEVER use AirDrop. NEVER send a file to an unknown or unverified device. The Share sheet may list nearby devices by name; if the only route you can see is a device, do not tap it.
- The only allowed Share destination is `Save to Files`, into an iCloud Drive folder the human agreed to for this job.
- `stop_and_report` immediately, without further taps, on any passcode prompt, Face ID or Touch ID prompt, Apple ID or iCloud sign-in prompt, "Trust this device" prompt, or any screen asking to confirm identity. The human handles it, then you resume only when told.
- Never tap anything that moves money, changes account settings, or accepts terms. Open, view, and export statements only.
- Two failed attempts on the same statement: stop and report `STATUS: auth_blocked` or `STATUS: partial`. A disconnected mirroring window counts as one failed attempt.
- Stay inside the mirroring window. Every click or drag coordinate must lie inside the window bounds found in step 1.

## 1. Find the window bounds (Quartz)

The window position changes between sessions, so read it before every batch. Query the window list for the owner name `iPhone Mirroring`:

```python
import Quartz

windows = Quartz.CGWindowListCopyWindowInfo(
    Quartz.kCGWindowListOptionOnScreenOnly, Quartz.kCGNullWindowID
)
mirror = next(
    (w for w in windows if w.get("kCGWindowOwnerName") == "iPhone Mirroring"), None
)
if mirror is None:
    raise SystemExit("stop_and_report: iPhone Mirroring window not found")
bounds = mirror["kCGWindowBounds"]      # X, Y, Width, Height in screen points
window_id = mirror["kCGWindowNumber"]   # used by screencapture -l
```

If no window is returned, stop and report; do not start or reconnect the session yourself. Convert every phone-relative point to a screen point as `(X + dx, Y + dy)` and reject any point outside `[X, X + Width) x [Y, Y + Height)`.

## 2. Look before you tap (`screencapture`)

Capture the window to see the current screen, and again after every action to confirm its effect:

```
screencapture -x -l <window_id> /tmp/mirror_step.png
screencapture -x -R <X>,<Y>,<Width>,<Height> /tmp/mirror_region.png
```

`-l` captures one window by id and `-R` captures a screen rectangle; `-x` suppresses the shutter sound. Read the image to find the next control. Do not click blind: take a fresh capture after each tap and compare it with what you expected.

## 3. Click and swipe (`cliclick`)

`cliclick` drives the pointer in screen coordinates:

```
cliclick c:<x>,<y>                   # click
cliclick w:400 c:<x>,<y>             # wait 400 ms, then click
cliclick dd:<x>,<y1> du:<x>,<y2>     # drag from y1 to y2: a swipe to scroll the list
```

`cliclick` has no scroll-wheel command; scroll a statement list with a short vertical drag inside the window. Insert `w:` waits so the mirrored screen can redraw before the next capture.

## 4. Export one statement: Share, Save to Files

For each statement:

1. Open the statement in the app so it renders as a document.
2. Tap the Share control.
3. In the Share sheet, tap `Save to Files`. If `Save to Files` is not on the first row, swipe the action list; do not fall back to any device-to-device option.
4. In the Files picker, choose the agreed iCloud Drive folder and tap Save. Name the file with the canonical pattern `{institution_slug}_{last4}_stmt_{year}_{month}.pdf` where the picker allows renaming; otherwise rename it on the Mac in step 5.

## 5. Poll the iCloud Drive folder and verify

The file arrives on the Mac under the iCloud Drive container:

```
~/Library/Mobile Documents/com~apple~CloudDocs/<agreed folder>/
```

Poll that folder until the new file appears and its size is stable across two checks a few seconds apart. A name that starts with a dot and ends in `.icloud` is a placeholder that has not downloaded yet; request it with `brctl download <path>` and keep polling. Do not poll forever: give up after the two-attempt timebox.

Verify before counting the file:

```
head -c 5 <file>        # must print %PDF-
stat -f %z <file>       # size in bytes, must be > 5120 (more than 5 KB)
```

A file that does not begin with `%PDF-`, or is 5 KB or smaller, is a failed attempt. Copy verified files into the job's working folder under the canonical name, then register each one:

```
finance_cli agent artifact put --file <path> --commit --reason "<why>"
```

The `sha256` in your `manifest.json` row (`method: phone_mirror`, `technique: iphone_mirroring_files_icloud`, `native: true`) must resolve to the `agent_artifacts` row that command creates. Leave unverified files out of the manifest and out of the `FILES: <n> verified` count in your report.

## 6. Known failure modes

- The mirroring window disconnects when the phone is picked up or locked. Report it; the human reconnects. Re-run step 1 afterwards because the window may have moved.
- A stale folder listing can show an older file with the same name. Compare size and the first bytes with the statement you just exported before counting it.
- Cards and wallets often list a statement for the cycle that straddles the year boundary; export it as well so opening and closing balances can be checked.
- Report `NONE` for tax forms when the app offers none, with the caveat "portal availability != issuer certification".
