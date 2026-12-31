use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use kairos_core::credit::{BRIDGE_WAIT_SECS, TRIP_CHANGED_SECS, TRIP_MAX_SECS};
use kairos_core::event::{App, Event, Kind};
use serde_json::{json, Value};

use crate::app::{self, Page, COMPOSER};
use crate::credit::{meet, secs, union, Span, LOOKS};
use crate::harness;
use crate::model::Model;
use crate::pane::{self, Pane, Window};
use crate::person::Person;
use crate::remote::{Client, Kind as RemoteKind};
use crate::scenario::{Act, Scenario, Turn};
use crate::{now, STRAY_ENV};

const PORT: u16 = 9333;
const T3_PORT: u16 = 3773;
const PROJECT: &str = "remoteproj";
const THREAD_TITLE: &str = "figs-remote";

const SEED_PROMPT: &str = "hello from the host";
const PROMPT_1: &str = "please write a short note about cherries and commit it";
const PROMPT_2: &str = "please write a short note about plums and commit it";
const PROMPT_3: &str = "please write a short note about olives and commit it";

const REPLY_SEED: &str = "Finished seed. I wrote notes.md and committed it so remoteproj is ready on the host.";
const REPLY_1: &str = "Finished cherries. I wrote cherries.md with a short note about cherries and committed it to remoteproj.";
const REPLY_2: &str = "Finished plums. I wrote plums.md with a short note about plums and committed it to remoteproj.";
const REPLY_3: &str = "Finished olives. I wrote olives.md with a short note about olives and committed it to remoteproj.";

fn two_scenario() -> Scenario {
    Scenario {
        name: "t3-two",
        turns: vec![
            Turn {
                prompt: SEED_PROMPT,
                acts: vec![
                    Act::Write { path: "notes.md", content: "# remoteproj\n" },
                    Act::Shell { cmd: "git add -A" },
                    Act::Shell { cmd: "git commit -m \"start notes\"" },
                ],
                say: REPLY_SEED,
                ..Turn::default()
            },
            Turn {
                prompt: PROMPT_1,
                acts: vec![
                    Act::Write { path: "cherries.md", content: "sweet red cherries\n" },
                    Act::Shell { cmd: "git add -A" },
                    Act::Shell { cmd: "git commit -m \"add cherries\"" },
                ],
                say: REPLY_1,
                wait: 20,
                ..Turn::default()
            },
            Turn {
                prompt: PROMPT_2,
                acts: vec![
                    Act::Write { path: "plums.md", content: "ripe purple plums\n" },
                    Act::Shell { cmd: "git add -A" },
                    Act::Shell { cmd: "git commit -m \"add plums\"" },
                ],
                say: REPLY_2,
                wait: 25,
                ..Turn::default()
            },
            Turn {
                prompt: PROMPT_3,
                acts: vec![
                    Act::Write { path: "olives.md", content: "green olives\n" },
                    Act::Shell { cmd: "git add -A" },
                    Act::Shell { cmd: "git commit -m \"add olives\"" },
                ],
                say: REPLY_3,
                wait: 10,
                ..Turn::default()
            },
        ],
    }
}

fn flag(args: &[String], name: &str) -> Result<String> {
    opt_flag(args, name).with_context(|| format!("missing --{name}"))
}

fn opt_flag(args: &[String], name: &str) -> Option<String> {
    let want = format!("--{name}");
    args.windows(2).find(|w| w[0] == want).map(|w| w[1].clone())
}

fn urlenc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn write_account(kd: &Path, server: &str, token: &str) -> Result<()> {
    fs::create_dir_all(kd)?;
    let path = kd.join("account.json");
    let body = json!({ "server": server, "token": token, "username": "tester" });
    fs::write(&path, serde_json::to_string_pretty(&body)?)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

fn spawn_kairosd(kairosd: &Path, home: &Path, kd: &Path, run: &Path) -> Result<Child> {
    let log = |name: &str| OpenOptions::new().create(true).append(true).open(run.join(name));
    let mut cmd = Command::new(kairosd);
    cmd.env("HOME", home).env("USERPROFILE", home).env("KAIROS_DIR", kd);
    cmd.stdin(Stdio::null()).stdout(log("kairosd.out")?).stderr(log("kairosd.err")?);
    for k in STRAY_ENV {
        cmd.env_remove(k);
    }
    let mut child = cmd.spawn().context("starting kairosd")?;
    sleep(Duration::from_secs(2));
    if let Ok(Some(status)) = child.try_wait() {
        let err = fs::read_to_string(run.join("kairosd.err")).unwrap_or_default();
        bail!("kairosd quit right away ({status}): {}", err.lines().last().unwrap_or_default());
    }
    Ok(child)
}

fn t3_pairing_json(t3: &Path, home: &Path) -> Result<Value> {
    let mut cmd = Command::new(t3);
    cmd.args(["auth", "pairing", "create", "--json"]).stdin(Stdio::null());
    cmd.env("HOME", home).env("USERPROFILE", home).env("T3CODE_HOME", home.join(".t3"));
    for k in STRAY_ENV {
        cmd.env_remove(k);
    }
    let said = harness::output(&mut cmd).context("t3 auth pairing create")?;
    let start = said.find('{').context("t3 auth pairing create gave no JSON")?;
    serde_json::from_str(said[start..].trim()).context("bad JSON from t3 auth pairing create")
}

fn wait_http(url: &str, within: Duration) -> Result<()> {
    let until = Instant::now() + within;
    let mut last = String::new();
    while Instant::now() < until {
        match Command::new("curl").args(["-sS", "-m", "5", "-o", "/dev/null", "-w", "%{http_code}", url]).output() {
            Ok(o) => {
                let code = String::from_utf8_lossy(&o.stdout).trim().to_string();
                if matches!(code.as_str(), "200" | "301" | "302" | "307" | "308" | "401" | "404") {
                    return Ok(());
                }
                last = format!("code={code} stderr={}", String::from_utf8_lossy(&o.stderr).trim());
            }
            Err(e) => last = e.to_string(),
        }
        sleep(Duration::from_secs(2));
    }
    bail!("{url} never answered ({last})")
}

fn copy_events(kd: &Path, to: &Path) -> Result<()> {
    let mut out = String::new();
    let mut files: Vec<PathBuf> = fs::read_dir(kd)?.filter_map(|e| e.ok()).map(|e| e.path()).collect();
    files.retain(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl")));
    files.sort();
    for f in files {
        out.push_str(&fs::read_to_string(f)?);
    }
    fs::write(to, out)?;
    Ok(())
}

fn upload_caught_up(kd: &Path) -> bool {
    let mut last_hash = None;
    let mut files: Vec<PathBuf> = fs::read_dir(kd).ok().into_iter().flatten().filter_map(|e| e.ok()).map(|e| e.path()).collect();
    files.retain(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("events-") && n.ends_with(".jsonl")));
    files.sort();
    if let Some(last) = files.last() {
        if let Ok(text) = fs::read_to_string(last) {
            if let Some(line) = text.lines().rev().find(|l| !l.trim().is_empty()) {
                if let Ok(v) = serde_json::from_str::<Value>(line) {
                    last_hash = v["hash"].as_str().map(str::to_string);
                }
            }
        }
    }
    let Some(last_hash) = last_hash else { return false };
    let Ok(up) = fs::read_to_string(kd.join("upload.json")) else { return false };
    let Ok(v) = serde_json::from_str::<Value>(&up) else { return false };
    v["last_hash"].as_str() == Some(last_hash.as_str())
}

fn wait_upload(kd: &Path, within: Duration) {
    let until = Instant::now() + within;
    while Instant::now() < until {
        if upload_caught_up(kd) {
            sleep(Duration::from_secs(3));
            return;
        }
        sleep(Duration::from_secs(2));
    }
}

fn wait_present_after(kd: &Path, after: f64, within: Duration) {
    let until = Instant::now() + within;
    while Instant::now() < until {
        if let Ok(evs) = crate::events(kd) {
            if evs.iter().any(|e| e["kind"] == "present" && e["ts"].as_f64().is_some_and(|t| t > after)) {
                return;
            }
        }
        sleep(Duration::from_millis(500));
    }
}

pub fn host(args: &[String]) -> Result<bool> {
    let kairosd = PathBuf::from(flag(args, "kairosd")?);
    let work = std::path::absolute(flag(args, "work")?)?;
    let t3 = PathBuf::from(flag(args, "t3")?);
    let t3_url = flag(args, "t3-url")?;
    let kairos_url = flag(args, "kairos-url")?;
    let host_token = flag(args, "host-token")?;
    let client_token = flag(args, "client-token")?;
    let bridge = PathBuf::from(flag(args, "bridge")?);
    let stop = PathBuf::from(flag(args, "stop")?);
    let out = PathBuf::from(flag(args, "out")?);
    fs::create_dir_all(&out)?;

    let run = work.join("host");
    let home = run.join("home");
    let project = run.join(PROJECT);
    let kd = run.join("kd");
    let _ = fs::remove_dir_all(&run);
    fs::create_dir_all(&home)?;
    fs::create_dir_all(&kd)?;
    crate::repo(&project)?;

    let tools = crate::tools_dir(&work)?;
    let opencode = harness::find("opencode")?;
    let (oc_bin, oc_ver) = opencode.install("latest", &tools)?;
    eprintln!("t3-host: opencode {oc_ver} at {}", oc_bin.display());

    let scenario = Arc::new(two_scenario());
    let model = Model::by_text(scenario, project.clone())?;
    let model_url = format!("http://127.0.0.1:{}", model.port);
    let launch = (opencode.prepare)(&home, &project, &model_url, &oc_ver)?;

    let t3_data = home.join(".t3").join("userdata");
    fs::create_dir_all(&t3_data)?;
    fs::write(
        t3_data.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "providerInstances": {
                "opencode": { "driver": "opencode", "enabled": true }
            }
        }))?,
    )?;

    write_account(&kd, "http://127.0.0.1:8787", &host_token)?;
    let mut daemon = spawn_kairosd(&kairosd, &home, &kd, &run)?;

    let t3_log = OpenOptions::new().create(true).append(true).open(run.join("t3.log"))?;
    let oc_dir = oc_bin.parent().context("opencode has no folder")?;
    let path = std::env::join_paths(std::iter::once(oc_dir.to_path_buf()).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())))?;
    let mut t3_cmd = Command::new(&t3);
    t3_cmd.args(["serve", "--host", "0.0.0.0", "--port", &T3_PORT.to_string()]);
    t3_cmd.env("HOME", &home).env("USERPROFILE", &home).env("T3CODE_HOME", home.join(".t3")).env("PATH", &path);
    for (k, v) in &launch.env {
        t3_cmd.env(k, v);
    }
    for k in STRAY_ENV {
        t3_cmd.env_remove(k);
    }
    t3_cmd.stdin(Stdio::null()).stdout(t3_log.try_clone()?).stderr(t3_log);
    let mut t3_child = t3_cmd.spawn().context("starting t3 serve")?;

    let local_origin = format!("http://127.0.0.1:{T3_PORT}");
    wait_http(&local_origin, Duration::from_secs(60))?;
    sleep(Duration::from_secs(3));

    let mut add = Command::new(&t3);
    add.args(["project", "add"]).arg(&project);
    add.env("HOME", &home).env("USERPROFILE", &home).env("T3CODE_HOME", home.join(".t3")).env("PATH", &path);
    for k in STRAY_ENV {
        add.env_remove(k);
    }
    let add_out = add.output().context("t3 project add")?;
    eprintln!("t3-host: project add status={} stdout={}", add_out.status, String::from_utf8_lossy(&add_out.stdout).trim());

    let local_pair = t3_pairing_json(&t3, &home)?;
    let keys: Vec<&String> = local_pair.as_object().into_iter().flat_map(|m| m.keys()).collect();
    eprintln!("t3-host: pairing json keys={keys:?}");
    let local_cred = local_pair["credential"].as_str().context("no credential in pairing json")?.to_string();
    let mut seed_client = Client::from_code(&local_origin, &local_cred, RemoteKind::Web)?;

    let mut project_id = None;
    let until = Instant::now() + Duration::from_secs(30);
    while Instant::now() < until {
        if let Ok(shell) = seed_client.shell() {
            if let Some(list) = shell["projects"].as_array() {
                if let Some(pr) = list.iter().find(|p| {
                    p["workspaceRoot"].as_str().is_some_and(|w| w.ends_with(PROJECT)) || p["title"].as_str() == Some(PROJECT)
                }) {
                    project_id = pr["id"].as_str().map(str::to_string);
                    break;
                }
            }
        }
        sleep(Duration::from_secs(1));
    }
    let project_id = project_id.context("t3 serve never listed remoteproj")?;
    let model_sel = json!({ "provider": "opencode", "model": "lab/test-model", "providerInstanceId": "opencode" });
    let thread_id = seed_client.launch_in(&project_id, THREAD_TITLE, model_sel, SEED_PROMPT)?;
    eprintln!("t3-host: launched seed thread {thread_id} in project {project_id}");

    let until = Instant::now() + Duration::from_secs(150);
    while !model.said(0) {
        if let Ok(Some(s)) = t3_child.try_wait() {
            bail!("t3 serve exited early: {s}");
        }
        if Instant::now() > until {
            bail!("seed turn never finished");
        }
        sleep(Duration::from_millis(500));
    }
    eprintln!("t3-host: seed turn finished");
    sleep(Duration::from_secs(10));

    wait_http(&t3_url, Duration::from_secs(120))?;
    let client_pair = t3_pairing_json(&t3, &home)?;
    let cred = client_pair["credential"].as_str().context("no credential for client")?.to_string();
    let direct_pair = format!("{}#token={}", t3_url.trim_end_matches('/'), urlenc(&cred));
    let app_pair = format!("t3code://pair?pairingUrl={}", urlenc(&direct_pair));
    let host_pair = format!("t3code://pair?host={}&label=host#token={}", urlenc(t3_url.trim_end_matches('/')), urlenc(&cred));
    fs::write(
        &bridge,
        serde_json::to_string_pretty(&json!({
            "t3_url": t3_url.trim_end_matches('/'),
            "t3_cred": cred,
            "t3_direct_pair": direct_pair,
            "t3_pair_url": app_pair,
            "t3_host_pair": host_pair,
            "kairos_url": kairos_url.trim_end_matches('/'),
            "client_token": client_token,
            "project": PROJECT,
            "thread_title": THREAD_TITLE,
            "thread_id": thread_id,
        }))?,
    )?;
    eprintln!("t3-host: bridge written to {}", bridge.display());

    let until = Instant::now() + Duration::from_secs(25 * 60);
    while !stop.exists() && Instant::now() < until {
        if let Ok(Some(s)) = t3_child.try_wait() {
            eprintln!("t3-host: t3 serve exited unexpectedly: {s}");
            break;
        }
        sleep(Duration::from_secs(2));
    }
    eprintln!("t3-host: stop signal seen, waiting for final kairosd upload");
    sleep(Duration::from_secs(65));
    wait_upload(&kd, Duration::from_secs(60));

    let _ = daemon.kill();
    let _ = daemon.wait();
    let _ = t3_child.kill();
    let _ = t3_child.wait();
    let _ = Command::new(&oc_bin).args(&launch.after).current_dir(&project).env("HOME", &home).output();

    copy_events(&kd, &out.join("host-events.jsonl"))?;
    for (src, dst) in [
        (run.join("kairosd.out"), out.join("kairosd.out")),
        (run.join("kairosd.err"), out.join("kairosd.err")),
        (run.join("t3.log"), out.join("t3.log")),
    ] {
        let _ = fs::copy(src, dst);
    }
    let requests: String = model.requests().iter().map(|r| format!("{r}\n")).collect();
    fs::write(out.join("model-requests.jsonl"), requests)?;
    Ok(true)
}

#[cfg(target_os = "linux")]
fn find_t3_window(pid: u32) -> Option<Window> {
    let by_pid = Command::new("xdotool").args(["search", "--onlyvisible", "--pid", &pid.to_string()]).output().ok()?;
    let ids = String::from_utf8_lossy(&by_pid.stdout);
    if let Some(id) = ids.lines().map(str::trim).filter(|l| !l.is_empty()).last() {
        return Some(Window(id.to_string()));
    }
    let by_name = Command::new("xdotool").args(["search", "--onlyvisible", "--name", "T3 Code"]).output().ok()?;
    let ids = String::from_utf8_lossy(&by_name.stdout);
    ids.lines().map(str::trim).filter(|l| !l.is_empty()).last().map(|s| Window(s.to_string()))
}

#[cfg(windows)]
fn find_t3_window(pid: u32) -> Option<Window> {
    use windows_sys::core::BOOL;
    use windows_sys::Win32::Foundation::{HWND, LPARAM};
    use windows_sys::Win32::UI::WindowsAndMessaging::{EnumWindows, GetForegroundWindow, GetWindowTextLengthW, GetWindowThreadProcessId, IsWindowVisible};

    struct Ctx {
        pid: u32,
        found: usize,
    }
    unsafe extern "system" fn visit(hwnd: HWND, lparam: LPARAM) -> BOOL {
        let ctx = &mut *(lparam as *mut Ctx);
        let mut wpid = 0u32;
        GetWindowThreadProcessId(hwnd, &mut wpid);
        if wpid == ctx.pid && IsWindowVisible(hwnd) != 0 && GetWindowTextLengthW(hwnd) > 0 {
            ctx.found = hwnd as usize;
            return 0;
        }
        1
    }
    let mut ctx = Ctx { pid, found: 0 };
    unsafe { EnumWindows(Some(visit), &mut ctx as *mut Ctx as LPARAM) };
    if ctx.found != 0 {
        return Some(Window(ctx.found.to_string()));
    }
    let fg = unsafe { GetForegroundWindow() };
    (!fg.is_null()).then(|| Window((fg as usize).to_string()))
}

#[cfg(not(any(target_os = "linux", windows)))]
fn find_t3_window(_pid: u32) -> Option<Window> {
    None
}

fn note(log: &mut Vec<Value>, what: &str) {
    let at = now();
    eprintln!("t3-client +{at:.3}: {what}");
    log.push(json!({ "at": at, "what": what }));
}

fn finish_onboarding(page: &mut Page) {
    let until = Instant::now() + Duration::from_secs(30);
    while Instant::now() < until {
        let t = page.text().unwrap_or_default();
        if t.contains("Skip for now") {
            let _ = page.click("Skip for now");
            sleep(Duration::from_secs(2));
            continue;
        }
        if t.contains("Start without an agent") {
            let _ = page.click("Start without an agent");
            sleep(Duration::from_secs(2));
            continue;
        }
        if t.contains("Start without a project") {
            let _ = page.click("Start without a project");
            sleep(Duration::from_secs(2));
            continue;
        }
        if t.contains(THREAD_TITLE) || t.contains("New thread") || t.contains("Settings") {
            break;
        }
        sleep(Duration::from_secs(1));
    }
}

fn click_confirm_dialog(page: &mut Page) -> bool {
    let find = r#"(() => {
        const dlg = [...document.querySelectorAll('[role=dialog], [role=alertdialog]')].find(d => d.getBoundingClientRect().width > 0);
        if (!dlg) return null;
        const btns = [...dlg.querySelectorAll('button')].filter(b => {
            const r = b.getBoundingClientRect();
            const txt = (b.innerText || '').trim().toLowerCase();
            return r.width > 0 && r.height > 0 && !b.disabled && txt && !['cancel', 'close', 'no', 'dismiss'].includes(txt);
        });
        return btns[btns.length - 1] || null;
    })()"#;
    page.click_at(find, "dialog confirm button").is_ok()
}

fn set_input(page: &mut Page, selector: &str, value: &str) -> Result<bool> {
    let v = page.eval(&format!(
        r#"(() => {{
            const inp = document.querySelector({selector:?});
            if (!inp) return false;
            const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value')?.set;
            inp.focus();
            if (setter) setter.call(inp, {value:?}); else inp.value = {value:?};
            inp.dispatchEvent(new Event('input', {{ bubbles: true }}));
            inp.dispatchEvent(new Event('change', {{ bubbles: true }}));
            return true;
        }})()"#
    ))?;
    Ok(v == json!(true))
}

fn pair_desktop(_exe: &Path, _home: &Path, page: &mut Page, bridge: &Value, out: &Path) -> Result<()> {
    finish_onboarding(page);
    let _ = fs::write(out.join("page-onboarded.txt"), page.text().unwrap_or_default());

    let t3_url = bridge["t3_url"].as_str().context("no t3_url")?;
    let t3_cred = bridge["t3_cred"].as_str().context("no t3_cred")?;

    page.click_at(
        r#"[...document.querySelectorAll('button, a, [role=button]')].find(e => {
            const l = ((e.getAttribute('aria-label') || '') + ' ' + (e.getAttribute('title') || '') + ' ' + (e.innerText || '')).toLowerCase();
            return l.includes('settings') && e.getBoundingClientRect().width > 0;
        })"#,
        "Settings",
    )?;
    sleep(Duration::from_secs(2));
    page.wait_for(&["Environments"], Duration::from_secs(15))?;
    page.click("Environments")?;
    sleep(Duration::from_secs(2));
    let _ = fs::write(out.join("page-settings.txt"), page.text().unwrap_or_default());

    let opened = page.click_at(
        r#"document.querySelector('[aria-label="Add environment"]') || [...document.querySelectorAll('button')].find(b => {
            const r = b.getBoundingClientRect();
            return r.width > 0 && r.height > 0 && (b.innerText || '').trim().toLowerCase() === 'add environment';
        })"#,
        "Add environment",
    );
    if opened.is_err() {
        let _ = page.click("Connections");
        sleep(Duration::from_secs(1));
        page.click_at(
            r#"document.querySelector('[aria-label="Add environment"]') || [...document.querySelectorAll('button')].find(b => {
                const r = b.getBoundingClientRect();
                return r.width > 0 && r.height > 0 && (b.innerText || '').trim().toLowerCase() === 'add environment';
            })"#,
            "Add environment",
        )?;
    }
    sleep(Duration::from_secs(2));
    let _ = fs::write(out.join("page-add-env.txt"), page.text().unwrap_or_default());

    let host_sel = r#"document.querySelector('input[placeholder="backend.example.com"]')"#;
    let code_sel = r#"document.querySelector('input[placeholder="PAIRCODE"]')"#;
    page.click_at(host_sel, "Host input")?;
    page.type_text(t3_url)?;
    page.click_at(code_sel, "Pairing code input")?;
    page.type_text(t3_cred)?;
    let vals = page.eval(r#"[document.querySelector('input[placeholder="backend.example.com"]')?.value?.length || 0, document.querySelector('input[placeholder="PAIRCODE"]')?.value?.length || 0]"#);
    eprintln!("t3-client: Add Environment typed host/code lengths = {vals:?}");
    let _ = set_input;
    let _ = click_confirm_dialog;
    sleep(Duration::from_millis(500));
    let submit_sel = r#"(() => {
        const btns = [...document.querySelectorAll('button')].filter(b => {
            const r = b.getBoundingClientRect();
            const txt = (b.innerText || '').trim().toLowerCase();
            return r.width > 0 && r.height > 0 && !b.disabled && txt === 'add environment';
        });
        return btns[btns.length - 1] || null;
    })()"#;
    let count = page.eval(r#"[...document.querySelectorAll('button')].filter(b => { const r = b.getBoundingClientRect(); return r.width > 0 && r.height > 0 && (b.innerText || '').trim().toLowerCase() === 'add environment'; }).length"#);
    eprintln!("t3-client: visible 'Add environment' buttons = {count:?}");
    page.click_at(submit_sel, "Add environment submit")?;
    sleep(Duration::from_secs(6));
    let _ = fs::write(out.join("page-pair-submit.txt"), page.text().unwrap_or_default());

    let leave_settings = |page: &mut Page| {
        for _ in 0..3 {
            let t = page.text().unwrap_or_default();
            if !t.contains("Preferences") || !t.contains("Environments") {
                break;
            }
            let _ = page.key("Escape");
            sleep(Duration::from_millis(800));
            let t = page.text().unwrap_or_default();
            if t.contains("Preferences") && t.contains("Environments") {
                let _ = page.click_at(
                    r#"[...document.querySelectorAll('button, a, [role=button]')].find(e => {
                        const r = e.getBoundingClientRect();
                        const l = ((e.getAttribute('aria-label') || '') + ' ' + (e.getAttribute('title') || '') + ' ' + (e.innerText || '')).trim().toLowerCase();
                        return r.width > 0 && r.height > 0 && (l === 'back' || l === 'close settings' || l === 'back to app' || l === 'code');
                    })"#,
                    "leave settings",
                );
                sleep(Duration::from_secs(1));
            }
        }
    };

    let until = Instant::now() + Duration::from_secs(40);
    while Instant::now() < until {
        let t = page.text().unwrap_or_default();
        let paired = t.contains("Backend added") || t.contains(THREAD_TITLE) || t.contains(PROJECT);
        if paired {
            leave_settings(page);
            if page.text().unwrap_or_default().contains(THREAD_TITLE) {
                return Ok(());
            }
        }
        let dlg_open = page.eval("!!document.querySelector('[role=dialog], [role=alertdialog]')").unwrap_or(json!(false)) == json!(true);
        if !dlg_open && t.contains("Preferences") && t.contains("Environments") {
            leave_settings(page);
        }
        sleep(Duration::from_secs(1));
    }

    bail!("could not pair desktop app with remote host. Page:\n{}", page.text().unwrap_or_default())
}

fn click_thread(page: &mut Page, title: &str) -> Result<()> {
    let find = format!(
        "(() => {{
            const want = {title:?}.toLowerCase();
            return [...document.querySelectorAll('div, span, a, button')]
                .filter(e => {{
                    const r = e.getBoundingClientRect();
                    return r.width > 0 && r.height > 0 && r.left < 560 && (e.innerText || '').toLowerCase().includes(want);
                }})
                .sort((a, b) => (a.innerText || '').length - (b.innerText || '').length)[0] || null;
        }})()"
    );
    page.click_at(&find, title)
}

fn send_prompt(page: &mut Page, person: &Person, prompt: &str) -> Result<()> {
    page.click_at(COMPOSER, "the message box")?;
    person.busy(true);
    page.type_text(prompt)?;
    sleep(Duration::from_millis(500));
    page.key("Enter")?;
    for _ in 0..3 {
        sleep(Duration::from_millis(500));
        let left = page.eval("(document.querySelector('[data-testid=composer-editor]') || document.querySelector('[contenteditable=true]') || {}).innerText || ''")?;
        if left.as_str().is_some_and(|s| s.contains(&prompt[..prompt.len().min(16)])) {
            page.key("Enter")?;
        } else {
            break;
        }
    }
    person.busy(false);
    Ok(())
}

fn wait_reply(page: &mut Page, marker: &str, within: Duration) -> Result<()> {
    page.wait_for(&[marker], within)?;
    Ok(())
}

fn wait_focus_app(kd: &Path, app: &str, after: f64, within: Duration) -> Option<Value> {
    let until = Instant::now() + within;
    while Instant::now() < until {
        if let Ok(evs) = crate::events(kd) {
            if let Some(e) = evs.into_iter().rev().find(|e| e["kind"] == "focus" && e["app"] == app && e["ts"].as_f64().is_some_and(|t| t >= after)) {
                return Some(e);
            }
        }
        sleep(Duration::from_millis(400));
    }
    None
}

fn wait_focus_not_app(kd: &Path, app: &str, after: f64, within: Duration) -> Option<Value> {
    let until = Instant::now() + within;
    while Instant::now() < until {
        if let Ok(evs) = crate::events(kd) {
            if let Some(e) = evs.into_iter().rev().find(|e| e["kind"] == "focus" && e["app"] != app && e["ts"].as_f64().is_some_and(|t| t >= after)) {
                return Some(e);
            }
        }
        sleep(Duration::from_millis(400));
    }
    None
}

pub fn client(args: &[String]) -> Result<bool> {
    let kairosd = PathBuf::from(flag(args, "kairosd")?);
    let work = std::path::absolute(flag(args, "work")?)?;
    let bridge_path = PathBuf::from(flag(args, "bridge")?);
    let out = PathBuf::from(flag(args, "out")?);
    fs::create_dir_all(&out)?;

    let bridge: Value = serde_json::from_str(&fs::read_to_string(&bridge_path)?)?;
    let kairos_url = bridge["kairos_url"].as_str().context("no kairos_url")?;
    let client_token = bridge["client_token"].as_str().context("no client_token")?;

    let tools = crate::tools_dir(&work)?;
    let t3_app = app::find("t3code-opencode").context("no t3code-opencode app")?;
    let (exe, version) = t3_app.install("latest", &tools, Some(&work))?;
    eprintln!("t3-client: T3 Code {version} at {}", exe.display());

    let run = work.join("client");
    let home = run.join("home");
    let kd = run.join("kd");
    let away = work.join("away-plain");
    let _ = fs::remove_dir_all(&run);
    let _ = fs::remove_dir_all(&away);
    fs::create_dir_all(&home)?;
    fs::create_dir_all(&kd)?;
    fs::create_dir_all(&away)?;

    write_account(&kd, kairos_url, client_token)?;

    let person = Person::new(true)?;
    let pane = Pane::open(&run, &away)?;
    let away_win = pane.window.clone();
    sleep(Duration::from_secs(1));

    let mut daemon = spawn_kairosd(&kairosd, &home, &kd, &run)?;

    let app_log = OpenOptions::new().create(true).append(true).open(run.join("app.log"))?;
    let mut cmd = Command::new(&exe);
    cmd.arg(format!("--remote-debugging-port={PORT}"));
    if cfg!(target_os = "linux") {
        cmd.args(["--no-sandbox", "--disable-gpu", "--password-store=basic"]);
    }
    cmd.current_dir(&away).env("HOME", &home).env("USERPROFILE", &home);
    cmd.stdin(Stdio::null()).stdout(app_log.try_clone()?).stderr(app_log);
    for k in STRAY_ENV {
        cmd.env_remove(k);
    }
    let mut child = cmd.spawn().with_context(|| format!("starting {}", exe.display()))?;

    let mut log = Vec::new();
    let mut shown: Vec<(f64, f64, bool)> = Vec::new();

    let drove = (|| -> Result<()> {
        let mut page = Page::open_where(PORT, Duration::from_secs(90), |t| t["type"] == "page")?;
        page.wait_for(&["Welcome to T3 Code", "Add more agents", "Skip for now", "Settings", "Add project"], Duration::from_secs(90))?;
        let _ = fs::write(out.join("page-start.txt"), page.text().unwrap_or_default());

        let pair_res = pair_desktop(&exe, &home, &mut page, &bridge, &out);
        let _ = fs::write(out.join("page-after-pair.txt"), page.text().unwrap_or_default());
        pair_res?;

        let t3_win = find_t3_window(child.id()).context("could not find T3 Code window")?;
        let _ = pane::raise(&t3_win);
        sleep(Duration::from_secs(2));
        let start = now();
        let seen = wait_focus_app(&kd, "t3_code", 0.0, Duration::from_secs(15));
        eprintln!("t3-client: initial t3_code focus = {seen:?}");
        let mut t3_from = seen.as_ref().and_then(|e| e["ts"].as_f64()).unwrap_or(start);

        note(&mut log, "open remote thread");
        click_thread(&mut page, THREAD_TITLE)?;
        sleep(Duration::from_secs(1));
        wait_reply(&mut page, "Finished seed", Duration::from_secs(30))?;

        note(&mut log, "read seed 15 s");
        person.busy(true);
        sleep(Duration::from_secs(15));
        person.busy(false);

        note(&mut log, "prompt 1 cherries");
        send_prompt(&mut page, &person, PROMPT_1)?;
        note(&mut log, "sent cherries");
        wait_reply(&mut page, "Finished cherries", Duration::from_secs(120))?;
        note(&mut log, "reply cherries");

        note(&mut log, "read cherries 20 s");
        person.busy(true);
        sleep(Duration::from_secs(20));
        person.busy(false);

        note(&mut log, "prompt 2 plums");
        send_prompt(&mut page, &person, PROMPT_2)?;
        note(&mut log, "sent plums");
        sleep(Duration::from_secs(2));

        let away_start = now();
        shown.push((t3_from, away_start, true));
        note(&mut log, "switch away 65 s");
        pane::raise(&away_win)?;
        let other_seen = wait_focus_not_app(&kd, "t3_code", away_start, Duration::from_secs(12));
        eprintln!("t3-client: away focus = {other_seen:?}");
        person.busy(true);
        sleep(Duration::from_secs(65));
        person.busy(false);

        let away_end = now();
        shown.push((away_start, away_end, false));
        note(&mut log, "switch back");
        pane::raise(&t3_win)?;
        let back_seen = wait_focus_app(&kd, "t3_code", away_end, Duration::from_secs(12));
        eprintln!("t3-client: back focus = {back_seen:?}");
        t3_from = away_end;

        wait_reply(&mut page, "Finished plums", Duration::from_secs(120))?;
        note(&mut log, "reply plums");

        note(&mut log, "read plums 20 s");
        person.busy(true);
        sleep(Duration::from_secs(20));
        person.busy(false);

        note(&mut log, "prompt 3 olives");
        send_prompt(&mut page, &person, PROMPT_3)?;
        note(&mut log, "sent olives");
        wait_reply(&mut page, "Finished olives", Duration::from_secs(120))?;
        note(&mut log, "reply olives");

        note(&mut log, "read olives 15 s");
        person.busy(true);
        sleep(Duration::from_secs(15));
        person.busy(false);

        let done_at = now();
        shown.push((t3_from, done_at, true));
        note(&mut log, "done driving");
        let _ = fs::write(out.join("page-end.txt"), page.text().unwrap_or_default());

        sleep(Duration::from_secs(8));
        wait_present_after(&kd, done_at, Duration::from_secs(65));
        sleep(Duration::from_secs(65));
        wait_upload(&kd, Duration::from_secs(60));
        Ok(())
    })();

    person.busy(false);
    let _ = child.kill();
    let _ = child.wait();
    drop(pane);
    let _ = daemon.kill();
    let _ = daemon.wait();

    copy_events(&kd, &out.join("client-events.jsonl"))?;
    let done_lines: String = log.iter().map(|v| format!("{v}\n")).collect();
    fs::write(out.join("done.jsonl"), done_lines)?;
    fs::write(out.join("shown.json"), serde_json::to_string_pretty(&shown)?)?;
    fs::write(out.join("busy.json"), serde_json::to_string_pretty(&person.busy_times())?)?;
    fs::write(out.join("inputs.json"), serde_json::to_string_pretty(&person.inputs())?)?;
    fs::write(out.join("client-info.json"), serde_json::to_string_pretty(&json!({ "os": std::env::consts::OS, "t3_version": version }))?)?;
    for (src, dst) in [
        (run.join("kairosd.out"), out.join("kairosd.out")),
        (run.join("kairosd.err"), out.join("kairosd.err")),
        (run.join("app.log"), out.join("app.log")),
    ] {
        let _ = fs::copy(src, dst);
    }

    drove?;
    Ok(true)
}

fn read_jsonl_events(path: &Path) -> Result<Vec<Event>> {
    let mut out = Vec::new();
    for line in fs::read_to_string(path).with_context(|| path.display().to_string())?.lines() {
        if line.trim().is_empty() {
            continue;
        }
        out.push(serde_json::from_str::<Event>(line).with_context(|| format!("bad event in {}", path.display()))?);
    }
    out.sort_by(|a, b| a.ts.total_cmp(&b.ts));
    Ok(out)
}

fn seen_spans(events: &[Event]) -> Vec<Span> {
    let mut seen = Vec::new();
    let mut since = f64::MIN;
    for e in events {
        match e.kind {
            Kind::Start { .. } | Kind::Idle {} => since = e.ts,
            Kind::Present { .. } => seen.push(((e.ts - 60.0).max(since), e.ts)),
            _ => {}
        }
    }
    union(seen)
}

#[derive(Clone)]
struct SpanRow {
    device_id: i64,
    start: f64,
    end: f64,
    project: Option<String>,
    class: String,
}

fn parse_spans(path: &Path) -> Result<Vec<SpanRow>> {
    let v: Value = serde_json::from_str(&fs::read_to_string(path).with_context(|| path.display().to_string())?)?;
    let mut out = Vec::new();
    for r in v.as_array().context("spans file is not an array")? {
        out.push(SpanRow {
            device_id: r["device_id"].as_i64().context("span missing device_id")?,
            start: r["start_ts"].as_f64().context("span missing start_ts")?,
            end: r["end_ts"].as_f64().context("span missing end_ts")?,
            project: r["project"].as_str().map(str::to_string),
            class: r["class"].as_str().unwrap_or("?").to_string(),
        });
    }
    Ok(out)
}

fn overlap_secs(a: &[Span], b: &[Span]) -> f64 {
    secs(&meet(a, b))
}

pub fn check(args: &[String]) -> Result<bool> {
    let client_dir = PathBuf::from(flag(args, "client")?);
    let host_dir = PathBuf::from(flag(args, "host")?);
    let spans_path = PathBuf::from(flag(args, "spans")?);
    let rebuilt_path = opt_flag(args, "rebuilt").map(PathBuf::from);
    let clocks_path = opt_flag(args, "clocks").map(PathBuf::from);
    let project = opt_flag(args, "project").unwrap_or_else(|| PROJECT.to_string());
    let host_dev: i64 = flag(args, "host-device")?.parse()?;
    let client_dev: i64 = flag(args, "client-device")?.parse()?;

    let shown: Vec<(f64, f64, bool)> = serde_json::from_str(&fs::read_to_string(client_dir.join("shown.json"))?)?;
    let busy: Vec<Span> = serde_json::from_str(&fs::read_to_string(client_dir.join("busy.json"))?)?;
    let inputs: Vec<f64> = serde_json::from_str(&fs::read_to_string(client_dir.join("inputs.json"))?)?;
    let client_events = read_jsonl_events(&client_dir.join("client-events.jsonl"))?;
    let host_events = read_jsonl_events(&host_dir.join("host-events.jsonl"))?;
    let spans = parse_spans(&spans_path)?;
    let info: Value = fs::read_to_string(client_dir.join("client-info.json")).ok().and_then(|s| serde_json::from_str(&s).ok()).unwrap_or(json!({}));

    let mut problems = Vec::new();

    let a_spans: Vec<&SpanRow> = spans.iter().filter(|s| s.device_id == client_dev).collect();
    let b_spans: Vec<&SpanRow> = spans.iter().filter(|s| s.device_id == host_dev).collect();
    let a_union = union(a_spans.iter().map(|s| (s.start, s.end)).collect());
    let b_union = union(b_spans.iter().map(|s| (s.start, s.end)).collect());
    let both_union = union(spans.iter().map(|s| (s.start, s.end)).collect());

    let a_raw: f64 = a_spans.iter().map(|s| s.end - s.start).sum();
    let b_raw: f64 = b_spans.iter().map(|s| s.end - s.start).sum();
    let cross_overlap = overlap_secs(&a_union, &b_union);
    let a_self_overlap = a_raw - secs(&a_union);
    let b_self_overlap = b_raw - secs(&b_union);

    if cross_overlap > 0.5 {
        problems.push(format!("device A and B overlap by {cross_overlap:.1} s"));
    }
    if a_self_overlap > 0.5 {
        problems.push(format!("device A spans overlap themselves by {a_self_overlap:.1} s"));
    }
    if b_self_overlap > 0.5 {
        problems.push(format!("device B spans overlap themselves by {b_self_overlap:.1} s"));
    }

    let first = shown.first().map_or(0.0, |s| s.0);
    let mut wrong_proj: BTreeMap<String, f64> = BTreeMap::new();
    for s in &a_spans {
        if s.project.as_deref() != Some(project.as_str()) {
            *wrong_proj.entry(format!("{} {:?}", s.class, s.project)).or_default() += s.end - s.start;
        }
    }
    for (what, dur) in wrong_proj {
        if dur > 0.5 {
            problems.push(format!("{dur:.1} s on device A credited to {what}, expected {project}"));
        }
    }

    let mut allowed_t3: Vec<Span> = Vec::new();
    let mut owed_stretches: Vec<(f64, f64, bool)> = Vec::new();
    for &(from, to, is_t3) in &shown {
        if is_t3 {
            allowed_t3.push((from - LOOKS, to + LOOKS));
            owed_stretches.push((from + LOOKS, to, true));
        } else {
            let away_dur = to - from;
            let checked = (from + LOOKS, to);
            let during = secs(&meet(&a_union, &[checked]));
            if away_dur > TRIP_CHANGED_SECS.max(TRIP_MAX_SECS) + LOOKS && during > 1.0 {
                problems.push(format!("{during:.1} s credited while A's window was something else (+{:.0}..+{:.0} s)", from - first, to - first));
            }
        }
    }
    let allowed = union(allowed_t3);
    let outside = secs(&a_union) - secs(&meet(&a_union, &allowed));
    if outside > 1.0 {
        problems.push(format!("{outside:.1} s on device A fell outside any T3 Code window stretch"));
    }

    let near: Vec<Span> = inputs.iter().map(|&t| (t - 1.0, t + BRIDGE_WAIT_SECS + 2.0)).collect();
    let a_here = union(a_spans.iter().filter(|s| s.class != "remote").map(|s| (s.start, s.end)).collect());
    let hands_off = secs(&a_here) - secs(&meet(&a_here, &union(near)));
    if hands_off > 1.0 {
        problems.push(format!("{hands_off:.1} s on device A came more than {BRIDGE_WAIT_SECS:.0} s after last input"));
    }

    let seen = seen_spans(&client_events);
    let busy_seen = meet(&union(busy.clone()), &seen);
    let a_t3_focus = client_events.iter().filter(|e| matches!(&e.kind, Kind::Focus { app: Some(App::T3Code), .. })).count();
    let a_other_focus = client_events.iter().filter(|e| matches!(&e.kind, Kind::Focus { app, .. } if !matches!(app, Some(App::T3Code)))).count();
    let b_marked = host_events.iter().filter(|e| matches!(&e.kind, Kind::Prompt { via: Some(App::T3Code), .. })).count();
    let b_prompts = host_events.iter().filter(|e| matches!(&e.kind, Kind::Prompt { .. })).count();
    let b_replies = host_events.iter().filter(|e| matches!(&e.kind, Kind::ReplyDone { .. })).count();

    if !shown.iter().any(|s| s.2) || !shown.iter().any(|s| !s.2) {
        problems.push("shown.json must include both t3 and away stretches".to_string());
    }
    if secs(&union(busy.clone())) < 30.0 {
        problems.push(format!("script busy time too short ({:.1} s)", secs(&union(busy.clone()))));
    }
    if b_prompts < 4 {
        problems.push(format!("host saw only {b_prompts} prompts, expected at least 4 (seed + 3)"));
    }
    if b_marked < 3 {
        problems.push(format!("host saw only {b_marked} prompts marked via t3_code, expected at least 3"));
    }
    if a_t3_focus == 0 {
        problems.push("client saw no t3_code focus events".to_string());
    }
    if a_other_focus == 0 {
        problems.push("client saw no non-t3_code focus events".to_string());
    }
    if secs(&a_union) < 1.0 {
        problems.push("device A got under 1 s of credit".to_string());
    }

    for (from, to, _) in owed_stretches {
        let want = secs(&meet(&busy_seen, &[(from, to)]));
        let got = secs(&meet(&a_union, &[(from, to)]));
        if want > 0.0 && got < want - (0.1 * want).max(3.0) {
            problems.push(format!("T3 stretch +{:.0}..+{:.0} s: {got:.1} s credited for {want:.1} s busy", from - first, to - first));
        }
    }

    if let Some(rp) = rebuilt_path {
        let rebuilt = parse_spans(&rp)?;
        let rebuilt_total = secs(&union(rebuilt.iter().map(|s| (s.start, s.end)).collect()));
        let live_total = secs(&both_union);
        if (rebuilt_total - live_total).abs() > 0.5 {
            problems.push(format!("live upload total {live_total:.1} s differs from rebuild total {rebuilt_total:.1} s"));
        }
    }

    let mut by_class: BTreeMap<String, f64> = BTreeMap::new();
    for s in &a_spans {
        *by_class.entry(format!("{} {}", s.project.as_deref().unwrap_or("none"), s.class)).or_default() += s.end - s.start;
    }
    let class_str: Vec<String> = by_class.iter().map(|(k, v)| format!("{k} {v:.1}s")).collect();

    let os = info["os"].as_str().unwrap_or("?");
    let t3v = info["t3_version"].as_str().unwrap_or("?");
    let status = if problems.is_empty() { "PASS" } else { "FAIL" };
    println!("{status} t3-two {os} (T3 Code {t3v})");
    println!("  events A: {} total ({a_t3_focus} focus t3_code, {a_other_focus} other focus); B: {} total ({b_marked}/{b_prompts} prompts marked t3_code, {b_replies} reply_done)", client_events.len(), host_events.len());
    println!("  credit A: {} (raw {a_raw:.1}s, union {:.1}s); B: raw {b_raw:.1}s, union {:.1}s; cross-overlap {cross_overlap:.1}s; total carved {:.1}s", class_str.join(", "), secs(&a_union), secs(&b_union), secs(&both_union));
    println!("  script busy: {:.1}s total, {:.1}s seen by kairosd", secs(&union(busy)), secs(&busy_seen));
    if let Some(cp) = clocks_path {
        if let Ok(c) = fs::read_to_string(cp) {
            println!("  device_clocks: {}", c.trim());
        }
    }
    for &(from, to, is_t3) in &shown {
        let label = if is_t3 { "t3" } else { "away" };
        let b = secs(&meet(&busy_seen, &[(from, to)]));
        let g = secs(&meet(&a_union, &[(from, to)]));
        println!("  span {label:4} +{:.0}..+{:.0}s  busy_seen={b:.1}s  credit={g:.1}s", from - first, to - first);
    }
    for p in &problems {
        println!("  PROBLEM: {p}");
    }
    Ok(problems.is_empty())
}
