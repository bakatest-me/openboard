//! `openboard apply`: changes from another device or a connector, as change lines (see `feed`).
//!
//! Per field, the newest clock wins. A change that arrives after a newer edit to its field isn't
//! written, but it's kept in History as `older`, so it can be brought back. A change that breaks a
//! rule (a lane of another project, an empty title) is `refused` and kept with the reason. Every
//! line that isn't refused goes into this store's feed unchanged, so it travels on to the next
//! device. Each line is applied on its own savepoint: a refused line leaves nothing half done.

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use rusqlite::{Connection, OptionalExtension, params};

use crate::clock::{Clock, is_device_id};
use crate::db;
use crate::error::CoreError;
use crate::feed;
use crate::model::{
    Cycle, ItemLink, Lane, Module, OutsideLink, Pin, PinKind, Priority, Project, TaskItem, TaskKind, TaskLabel,
    TaskStatus, normalize_agent,
};

thread_local! {
    /// While `discard` undoes and rebuilds, the writes it borrows from here keep no History of their own.
    static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Keeps History quiet until it's dropped, error or not.
pub(crate) struct Quiet;

impl Quiet {
    pub(crate) fn start() -> Self {
        QUIET.with(|quiet| quiet.set(true));
        Self
    }
}

impl Drop for Quiet {
    fn drop(&mut self) {
        QUIET.with(|quiet| quiet.set(false));
    }
}

/// One change line, read from JSON.
#[derive(Debug, Clone)]
pub(crate) struct Line {
    pub id: String,
    pub clock: String,
    pub at: i64,
    pub device: String,
    pub actor: String,
    pub entity: String,
    pub entity_id: String,
    pub project_id: String,
    pub op: String,
    pub field: String,
    pub old: Value,
    pub new: Value,
}

impl Line {
    pub fn parse(value: &Value) -> Result<Self, String> {
        let text = |key: &str| value.get(key).and_then(Value::as_str).unwrap_or_default().to_string();
        let line = Self {
            id: text("id"),
            clock: text("clock"),
            at: value.get("at").and_then(Value::as_i64).unwrap_or_default(),
            device: text("device"),
            actor: text("actor"),
            entity: text("entity"),
            entity_id: text("entity_id"),
            project_id: text("project_id"),
            op: text("op"),
            field: text("field"),
            old: value.get("old").cloned().unwrap_or(Value::Null),
            new: value.get("new").cloned().unwrap_or(Value::Null),
        };
        if line.id.is_empty() {
            return Err("The change has no id.".into());
        }
        if !is_device_id(&line.device) {
            return Err(format!("'{}' is not a device id.", line.device));
        }
        match Clock::parse(&line.clock) {
            Some(clock) if clock.device == line.device => {}
            _ => return Err(format!("'{}' is not a clock of device {}.", line.clock, line.device)),
        }
        if !["project", "lane", "label", "cycle", "module", "task", "pin", "link", "outside"]
            .contains(&line.entity.as_str())
        {
            return Err(format!("Unknown kind of item '{}'.", line.entity));
        }
        if !["create", "set", "archive", "restore", "delete", "order"].contains(&line.op.as_str()) {
            return Err(format!("Unknown change '{}'.", line.op));
        }
        if line.entity_id.is_empty() && !(line.op == "order" && line.field == "projects") {
            return Err("The change names no item.".into());
        }
        Ok(line)
    }
}

/// What `apply` did with a batch of lines.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Summary {
    pub applied: u32,
    pub older: u32,
    pub refused: u32,
    /// Lines this store has already: its own, or ones brought in before.
    pub skipped: u32,
    /// Tasks given a new number because two devices made the same one.
    pub renumbered: u32,
    pub refusals: Vec<Refusal>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Refusal {
    pub id: String,
    pub reason: String,
}

pub(crate) enum Outcome {
    Applied,
    Older,
    Refused(String),
}

/// Applies `lines` in one write transaction and says what became of them.
pub(crate) fn apply(conn: &Connection, lines: &[Value]) -> Result<Summary, CoreError> {
    db::in_write(conn, || {
        let device = db::device_id(conn)?;
        let mut summary = Summary::default();
        for value in lines {
            let line = match Line::parse(value) {
                Ok(line) => line,
                Err(reason) => {
                    let id = value.get("id").and_then(Value::as_str).unwrap_or_default().to_string();
                    summary.refused += 1;
                    summary.refusals.push(Refusal { id, reason });
                    continue;
                }
            };
            if line.device == device || feed::has_line(conn, &line.id, &device)? {
                summary.skipped += 1;
                continue;
            }
            conn.execute_batch("SAVEPOINT apply_line")?;
            let outcome = match apply_line(conn, &line, &mut summary) {
                Ok(outcome) => outcome,
                Err(
                    error @ (CoreError::InvalidInput { .. } | CoreError::NotFound { .. } | CoreError::Import { .. }),
                ) => Outcome::Refused(error.to_string()),
                Err(error) => {
                    conn.execute_batch("ROLLBACK TO apply_line; RELEASE apply_line")?;
                    return Err(error);
                }
            };
            match outcome {
                Outcome::Applied | Outcome::Older => {
                    feed::insert_line(conn, &line)?;
                    conn.execute_batch("RELEASE apply_line")?;
                    if matches!(outcome, Outcome::Applied) {
                        summary.applied += 1;
                    } else {
                        summary.older += 1;
                    }
                }
                Outcome::Refused(reason) => {
                    conn.execute_batch("ROLLBACK TO apply_line; RELEASE apply_line")?;
                    record(conn, &line, "refused", Shown::raw(&line), &reason)?;
                    summary.refused += 1;
                    summary.refusals.push(Refusal { id: line.id.clone(), reason });
                }
            }
        }
        Ok(summary)
    })
}

pub(crate) fn apply_line(conn: &Connection, line: &Line, summary: &mut Summary) -> Result<Outcome, CoreError> {
    let seen = Clock::parse(&line.clock).ok_or_else(|| CoreError::invalid("The change has no clock."))?;
    db::see_clock(conn, &seen)?;
    let key = feed::clock_key(&line.op, &line.field);
    let current = feed::current_clock(conn, &line.entity, &line.entity_id, &key)?;
    let newer = line.clock > current;
    match line.op.as_str() {
        "create" if !exists(conn, &line.entity, &line.entity_id)? => {
            create(conn, line, summary)?;
            Ok(Outcome::Applied)
        }
        // Here already (two devices brought in one file, or it came another way): each field on its own.
        "create" => {
            let Value::Object(fields) = &line.new else { return Err(CoreError::invalid("The change has no item.")) };
            let mut any_newer = false;
            let here = row_map(conn, &line.entity, &line.entity_id)?;
            for (field, new) in fields {
                if NOT_SET.contains(&field.as_str()) || here.get(field) == Some(new) {
                    continue;
                }
                let one = Line { op: "set".into(), field: field.clone(), new: new.clone(), ..line.clone() };
                let current = feed::current_clock(conn, &line.entity, &line.entity_id, field)?;
                if line.clock > current {
                    set(conn, &one, summary)?;
                    any_newer = true;
                }
            }
            Ok(if any_newer { Outcome::Applied } else { older(conn, line)? })
        }
        _ if !exists(conn, &line.entity, &line.entity_id)? && !(line.op == "order" && line.entity_id.is_empty()) => {
            if line.op == "delete" {
                // Gone here too: nothing to do, but the line still travels on.
                return Ok(Outcome::Applied);
            }
            // Deleted here, then changed on another device after that: the change wins, so the item
            // comes back from the copy History kept, and the change goes on top of it.
            if newer && bring_back(conn, line, summary)? {
                return apply_line(conn, line, summary);
            }
            Err(CoreError::invalid(format!("This {} isn't on this device.", line.entity)))
        }
        _ if !newer => older(conn, line),
        "set" => {
            set(conn, line, summary)?;
            Ok(Outcome::Applied)
        }
        "archive" | "restore" => {
            archive(conn, line, line.op == "archive")?;
            Ok(Outcome::Applied)
        }
        "delete" => delete(conn, line),
        "order" => {
            order(conn, line)?;
            Ok(Outcome::Applied)
        }
        other => Err(CoreError::invalid(format!("Unknown change '{other}'."))),
    }
}

/// Recreates an item deleted on this device from the whole row its History kept. Whether the change
/// is newer than the delete is for the caller; this says whether there was a copy to bring back.
fn bring_back(conn: &Connection, line: &Line, summary: &mut Summary) -> Result<bool, CoreError> {
    let kept: Option<String> = conn
        .query_row(
            "SELECT old_raw FROM entity_change WHERE entity = ?1 AND entity_id = ?2 AND field = 'deleted'
             AND old_raw != '' ORDER BY seq DESC LIMIT 1",
            params![line.entity, line.entity_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(Ok(row @ Value::Object(_))) = kept.map(|text| serde_json::from_str::<Value>(&text)) else {
        return Ok(false);
    };
    let again = Line { op: "create".into(), field: String::new(), old: Value::Null, new: row, ..line.clone() };
    create(conn, &again, summary)?;
    Ok(true)
}

/// Fields a `set` never changes: what an item is and where it was made.
const NOT_SET: [&str; 4] = ["id", "project_id", "created_at", "sort_order"];

fn older(conn: &Connection, line: &Line) -> Result<Outcome, CoreError> {
    record(conn, line, "older", shown(conn, line)?, "")?;
    Ok(Outcome::Older)
}

pub(crate) fn exists(conn: &Connection, entity: &str, id: &str) -> Result<bool, CoreError> {
    let sql = format!("SELECT 1 FROM {} WHERE id = ?1", table(entity)?);
    Ok(conn.query_row(&sql, [id], |_| Ok(())).optional()?.is_some())
}

pub(crate) fn table(entity: &str) -> Result<&'static str, CoreError> {
    Ok(match entity {
        "project" => "project",
        "lane" => "lane",
        "label" => "label",
        "cycle" => "cycle",
        "module" => "module",
        "task" => "task",
        "pin" => "pin",
        "link" => "item_link",
        "outside" => "outside_link",
        other => return Err(CoreError::invalid(format!("Unknown kind of item '{other}'."))),
    })
}

pub(crate) fn from_value<T: DeserializeOwned>(value: Value, what: &str) -> Result<T, CoreError> {
    serde_json::from_value(value).map_err(|error| CoreError::invalid(format!("Not a valid {what}: {error}.")))
}

pub(crate) fn to_map<T: Serialize>(row: &T) -> Map<String, Value> {
    match serde_json::to_value(row) {
        Ok(Value::Object(map)) => map,
        _ => Map::new(),
    }
}

/// The row with one field replaced, read back as its type, so a wrong value is refused.
pub(crate) fn with_field<T: Serialize + DeserializeOwned>(
    row: &T,
    field: &str,
    value: &Value,
    what: &str,
) -> Result<T, CoreError> {
    let mut map = to_map(row);
    if !map.contains_key(field) {
        return Err(CoreError::invalid(format!("A {what} has no field '{field}'.")));
    }
    map.insert(field.into(), value.clone());
    from_value(Value::Object(map), what)
}

/// A task has one link per connector, and an outside item belongs to one task.
pub(crate) fn check_outside(conn: &Connection, link: &OutsideLink) -> Result<(), CoreError> {
    let same_item = db::outside_link_by(conn, &link.connector, Some(&link.outside_id), None)?
        .filter(|other| other.outside_id == link.outside_id && other.id != link.id);
    if same_item.is_some() {
        return Err(CoreError::invalid(format!("Another item has that {} link already.", link.connector)));
    }
    let same_task = db::outside_links(conn, Some(&link.task_id), Some(&link.connector))?;
    if same_task.iter().any(|other| other.id != link.id) {
        return Err(CoreError::invalid(format!("This item has a {} link already.", link.connector)));
    }
    Ok(())
}

fn required_name(name: &str, what: &str) -> Result<(), CoreError> {
    if name.trim().is_empty() {
        return Err(CoreError::invalid(format!("{what} can't be empty.")));
    }
    Ok(())
}

fn in_project(conn: &Connection, entity: &str, id: &str, project_id: &str) -> Result<(), CoreError> {
    let sql = format!("SELECT project_id FROM {} WHERE id = ?1", table(entity)?);
    let found: Option<String> = conn.query_row(&sql, [id], |row| row.get(0)).optional()?;
    match found {
        Some(found) if found == project_id => Ok(()),
        Some(_) => Err(CoreError::invalid(format!("That {entity} belongs to another project."))),
        None => Err(CoreError::invalid(format!("That {entity} isn't on this device."))),
    }
}

// MARK: Create

fn create(conn: &Connection, line: &Line, summary: &mut Summary) -> Result<(), CoreError> {
    let mut row = match &line.new {
        Value::Object(map) => map.clone(),
        _ => return Err(CoreError::invalid("The change has no item.")),
    };
    if row.get("id").and_then(Value::as_str) != Some(line.entity_id.as_str()) {
        return Err(CoreError::invalid("The item's id doesn't match the change."));
    }
    match line.entity.as_str() {
        "project" => {
            let project: Project = from_value(Value::Object(row), "project")?;
            required_name(&project.name, "A project name")?;
            let key = db::unique_key(conn, &project.key, &project.id)?;
            db::write_project(conn, &Project { key, ..project })?;
        }
        "lane" => {
            let lane: Lane = from_value(Value::Object(row), "lane")?;
            required_name(&lane.name, "A lane name")?;
            require_project(conn, &lane.project_id)?;
            db::write_lane(conn, &lane)?;
        }
        "label" => {
            let label: TaskLabel = from_value(Value::Object(row), "label")?;
            required_name(&label.name, "A label name")?;
            require_project(conn, &label.project_id)?;
            db::write_label(conn, &label)?;
        }
        "cycle" => {
            let cycle: Cycle = from_value(Value::Object(row), "cycle")?;
            require_project(conn, &cycle.project_id)?;
            db::write_cycle(conn, &cycle)?;
        }
        "module" => {
            let module: Module = from_value(Value::Object(row), "module")?;
            required_name(&module.name, "A module name")?;
            require_project(conn, &module.project_id)?;
            db::write_module(conn, &module)?;
        }
        "link" => {
            let link: ItemLink = from_value(Value::Object(row), "link")?;
            crate::store::check_new_link(conn, &link)?;
            db::write_item_link(conn, &link)?;
        }
        "outside" => {
            let link: OutsideLink = from_value(Value::Object(row), "outside link")?;
            let link = OutsideLink { connector: normalize_agent(&link.connector)?, ..link };
            db::task(conn, &link.task_id)?;
            check_outside(conn, &link)?;
            db::write_outside_link(conn, &link)?;
        }
        "pin" => {
            let pin: Pin = from_value(Value::Object(row), "pin")?;
            let entity = match pin.kind {
                PinKind::Task => "task",
                PinKind::Cycle => "cycle",
                PinKind::Module => "module",
            };
            in_project(conn, entity, &pin.item_id, &pin.project_id)?;
            if db::pin_for_item(conn, pin.kind, &pin.item_id)?.is_some() {
                return Err(CoreError::invalid("That item is pinned already."));
            }
            db::write_pin(conn, &pin)?;
        }
        "task" => {
            // Claims stay on the device that made them; labels come as their own change.
            for field in ["agent", "agent_session", "agent_claim", "label_ids"] {
                row.remove(field);
            }
            let task: TaskItem = from_value(Value::Object(row), "task")?;
            required_name(&task.title, "A task title")?;
            require_project(conn, &task.project_id)?;
            in_project(conn, "lane", &task.lane_id, &task.project_id)?;
            let lane = db::lane(conn, &task.lane_id)?;
            for (entity, id) in [("module", &task.module_id), ("cycle", &task.cycle_id)] {
                if let Some(id) = id {
                    in_project(conn, entity, id, &task.project_id)?;
                }
            }
            if let Some(due) = &task.due_date {
                crate::model::validate_date(due)?;
            }
            let task = task.with_status(lane.status);
            db::write_task(conn, &task)?;
            db::sync_next_number(conn, &task.project_id)?;
            record(conn, line, "applied", Shown::text("created", "", &lane.name), "")?;
            settle_number(conn, &task, &line.clock, summary)?;
            return Ok(());
        }
        other => return Err(CoreError::invalid(format!("Unknown kind of item '{other}'."))),
    }
    record(conn, line, "applied", Shown::text("created", "", &line.entity_id), "")
}

fn require_project(conn: &Connection, id: &str) -> Result<(), CoreError> {
    if exists(conn, "project", id)? { Ok(()) } else { Err(CoreError::invalid("Its project isn't on this device.")) }
}

/// Two devices that made a task offline can give it the same number (`WEB-13` on both). The one made
/// later moves to the next free number, on every device the same way, and History says so.
fn settle_number(conn: &Connection, task: &TaskItem, clock: &str, summary: &mut Summary) -> Result<(), CoreError> {
    let other: Option<String> = conn
        .query_row(
            "SELECT id FROM task WHERE project_id = ?1 AND number = ?2 AND id != ?3",
            params![task.project_id, task.number, task.id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(other) = other else { return Ok(()) };
    let other_clock = feed::current_clock(conn, "task", &other, "number")?;
    let ours = (clock.to_string(), task.id.clone());
    let theirs = (other_clock, other.clone());
    // The later one moves; with no clock for the other (made before sync), the incoming one does.
    let moving = if theirs.0.is_empty() || ours > theirs { task.id.clone() } else { other };
    let moving_task = db::task(conn, &moving)?;
    let number = db::take_task_number(conn, &moving_task.project_id)?;
    // A change of this device's own: it goes out through the feed like any edit.
    db::upsert_task(conn, &TaskItem { number, ..moving_task.clone() })?;
    let key = db::project(conn, &moving_task.project_id).map(|project| project.key).unwrap_or_default();
    let name = |number: i64| if key.is_empty() { number.to_string() } else { format!("{key}-{number}") };
    conn.prepare_cached(
        "INSERT INTO task_change (task_id, at, field, old_value, new_value, outcome, old_raw, new_raw)
         VALUES (?1, ?2, 'number', ?3, ?4, 'renumbered', ?5, ?6)",
    )?
    .execute(params![
        moving,
        db::now_millis(),
        name(moving_task.number),
        name(number),
        moving_task.number,
        number
    ])?;
    summary.renumbered += 1;
    Ok(())
}

// MARK: Set

pub(crate) fn set(conn: &Connection, line: &Line, summary: &mut Summary) -> Result<(), CoreError> {
    let shown = shown(conn, line)?;
    match line.entity.as_str() {
        "task" => set_task(conn, line, summary)?,
        "project" => {
            if line.field == "archived" {
                let archived = line.new.as_bool().unwrap_or(false);
                return archive(conn, line, archived);
            }
            let saved = db::project(conn, &line.entity_id)?;
            let mut project: Project = with_field(&saved, &line.field, &line.new, "project")?;
            required_name(&project.name, "A project name")?;
            project.key = db::unique_key(conn, &project.key, &project.id)?;
            db::write_project(conn, &project)?;
        }
        "lane" => {
            let saved = db::lane(conn, &line.entity_id)?;
            let lane: Lane = with_field(&saved, &line.field, &line.new, "lane")?;
            required_name(&lane.name, "A lane name")?;
            if lane.status != saved.status {
                if saved.status == TaskStatus::Backlog || lane.status == TaskStatus::Backlog {
                    return Err(CoreError::invalid("The backlog stays the backlog."));
                }
                // A task's status is always its lane's type.
                for task_id in db::task_ids_in_lane(conn, &lane.id)? {
                    let task = db::task(conn, &task_id)?.with_status(lane.status);
                    db::write_task(conn, &task)?;
                    crate::store::end_claim_if_finished(conn, &task, &line.actor)?;
                }
            }
            db::write_lane(conn, &lane)?;
        }
        "label" => {
            let label: TaskLabel = with_field(&db::label(conn, &line.entity_id)?, &line.field, &line.new, "label")?;
            required_name(&label.name, "A label name")?;
            db::write_label(conn, &label)?;
        }
        "cycle" => {
            let cycle: Cycle = with_field(&db::cycle(conn, &line.entity_id)?, &line.field, &line.new, "cycle")?;
            db::write_cycle(conn, &cycle)?;
        }
        "module" => {
            let module: Module = with_field(&db::module(conn, &line.entity_id)?, &line.field, &line.new, "module")?;
            required_name(&module.name, "A module name")?;
            db::write_module(conn, &module)?;
        }
        "pin" => return Err(CoreError::invalid("A pin changes only by its order.")),
        "link" => return Err(CoreError::invalid("A link is removed and added, never changed.")),
        "outside" => {
            let saved = db::outside_link(conn, &line.entity_id)?;
            let link: OutsideLink = with_field(&saved, &line.field, &line.new, "outside link")?;
            if link.task_id != saved.task_id || link.connector != saved.connector {
                return Err(CoreError::invalid("An outside link stays with its item and connector."));
            }
            check_outside(conn, &link)?;
            db::write_outside_link(conn, &link)?;
        }
        other => return Err(CoreError::invalid(format!("Unknown kind of item '{other}'."))),
    }
    record(conn, line, "applied", shown, "")
}

fn set_task(conn: &Connection, line: &Line, summary: &mut Summary) -> Result<(), CoreError> {
    let saved = db::task(conn, &line.entity_id)?;
    if NOT_SET.contains(&line.field.as_str())
        || ["agent", "agent_session", "agent_claim"].contains(&line.field.as_str())
    {
        return Err(CoreError::invalid(format!("A task's {} isn't changed this way.", line.field)));
    }
    if line.field == "label_ids" {
        let ids: Vec<String> = from_value(line.new.clone(), "list of labels")?;
        for id in &ids {
            in_project(conn, "label", id, &saved.project_id)?;
        }
        return db::write_task_labels(conn, &saved.id, &ids);
    }
    if line.field == "archived_at" {
        return archive(conn, line, !line.new.is_null());
    }
    let mut task: TaskItem = with_field(&saved, &line.field, &line.new, "task")?;
    required_name(&task.title, "A task title")?;
    if let Some(due) = &task.due_date {
        crate::model::validate_date(due)?;
    }
    for (entity, id) in [("module", &task.module_id), ("cycle", &task.cycle_id)] {
        if let Some(id) = id {
            in_project(conn, entity, id, &task.project_id)?;
        }
    }
    let lane = if line.field == "lane_id" {
        in_project(conn, "lane", &task.lane_id, &task.project_id)?;
        db::lane(conn, &task.lane_id)?
    } else {
        db::lane(conn, &saved.lane_id)?
    };
    if line.field == "status" && task.status != lane.status {
        return Err(CoreError::invalid("A task's status follows its lane; move it to another lane instead."));
    }
    task = task.with_status(lane.status);
    db::write_task(conn, &task)?;
    if line.field == "lane_id" {
        crate::store::end_claim_if_finished(conn, &task, &line.actor)?;
    }
    if line.field == "number" {
        db::sync_next_number(conn, &task.project_id)?;
        settle_number(conn, &task, &line.clock, summary)?;
    }
    Ok(())
}

// MARK: Archive, delete, order

pub(crate) fn archive(conn: &Connection, line: &Line, archived: bool) -> Result<(), CoreError> {
    let field = if archived { "archived" } else { "restored" };
    match line.entity.as_str() {
        "task" => {
            let saved = db::task(conn, &line.entity_id)?;
            let archived_at = archived.then(|| saved.archived_at.unwrap_or(line.at));
            let task = TaskItem { archived_at, ..saved };
            db::write_task(conn, &task)?;
            crate::store::end_claim_if_finished(conn, &task, &line.actor)?;
        }
        "project" => {
            let saved = db::project(conn, &line.entity_id)?;
            db::write_project(conn, &Project { archived, ..saved })?;
        }
        "module" => {
            let saved = db::module(conn, &line.entity_id)?;
            db::write_module(conn, &Module { archived, ..saved })?;
        }
        other => return Err(CoreError::invalid(format!("A {other} can't be archived."))),
    }
    record(conn, line, "applied", Shown::text(field, "", ""), "")
}

/// A delete from another device keeps what it can: a task or project is archived instead, so its
/// labels and History stay and it can be brought back. A lane goes only once it's empty.
fn delete(conn: &Connection, line: &Line) -> Result<Outcome, CoreError> {
    let newest = feed::current_clock(conn, &line.entity, &line.entity_id, "")?;
    if line.clock <= newest {
        // Edited here after it was deleted there: the edit wins and the item stays.
        return older(conn, line);
    }
    match line.entity.as_str() {
        "task" | "project" => {
            archive(conn, line, true)?;
            record(conn, line, "applied", Shown::text("deleted", "", ""), "Kept here as archived.")?;
            return Ok(Outcome::Applied);
        }
        "lane" if !db::task_ids_in_lane(conn, &line.entity_id)?.is_empty() => {
            return Err(CoreError::invalid("The lane still has tasks here."));
        }
        _ => {}
    }
    record(conn, line, "applied", Shown::text("deleted", &line.entity_id, ""), "")?;
    conn.execute(&format!("DELETE FROM {} WHERE id = ?1", table(&line.entity)?), [&line.entity_id])?;
    Ok(Outcome::Applied)
}

type OrderWriter = fn(&Connection, &[String]) -> Result<(), CoreError>;

/// A new order of projects, a project's lanes or pins, or a lane's tasks. Items the line doesn't know
/// (made here since) keep their place after the ones it lists.
pub(crate) fn order(conn: &Connection, line: &Line) -> Result<(), CoreError> {
    let wanted: Vec<String> = from_value(line.new.clone(), "order")?;
    let (sql, write): (&str, OrderWriter) = match (line.entity.as_str(), line.field.as_str()) {
        ("project", "projects") => {
            ("SELECT id FROM project WHERE ?1 = ?1 ORDER BY sort_order, created_at", db::write_project_order)
        }
        ("project", "lanes") => ("SELECT id FROM lane WHERE project_id = ?1 ORDER BY sort_order", db::write_lane_order),
        ("project", "pins") => {
            ("SELECT id FROM pin WHERE project_id = ?1 ORDER BY sort_order, id", db::write_pin_order)
        }
        ("lane", "tasks") => ("SELECT id FROM task WHERE lane_id = ?1 ORDER BY sort_order", db::write_task_order),
        (entity, field) => return Err(CoreError::invalid(format!("A {entity} has no order of {field}."))),
    };
    let present: Vec<String> =
        conn.prepare(sql)?.query_map([&line.entity_id], |row| row.get(0))?.collect::<Result<_, _>>()?;
    let mut ordered: Vec<String> = wanted.into_iter().filter(|id| present.contains(id)).collect();
    ordered.extend(present.into_iter().filter(|id| !ordered.contains(id)).collect::<Vec<_>>());
    write(conn, &ordered)?;
    if line.entity == "lane" {
        record(conn, line, "applied", Shown::text("order", "", ""), "")?;
    }
    Ok(())
}

// MARK: History

/// What History shows for a change: its field name there and both values as people read them, with
/// the raw values kept beside them for restoring.
pub(crate) struct Shown {
    field: String,
    old: String,
    new: String,
    old_raw: String,
    new_raw: String,
}

impl Shown {
    pub(crate) fn text(field: &str, old: &str, new: &str) -> Self {
        Self { field: field.into(), old: old.into(), new: new.into(), old_raw: String::new(), new_raw: String::new() }
    }

    pub(crate) fn raw(line: &Line) -> Self {
        let show = |value: &Value| match value {
            Value::Null => String::new(),
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        let field = if line.field.is_empty() { line.op.clone() } else { line.field.clone() };
        Self {
            field,
            old: show(&line.old),
            new: show(&line.new),
            old_raw: line.old.to_string(),
            new_raw: line.new.to_string(),
        }
    }
}

/// How History shows `line`'s change on this device, before it's applied.
pub(crate) fn shown(conn: &Connection, line: &Line) -> Result<Shown, CoreError> {
    if line.entity != "task" || line.op != "set" {
        let mut shown = Shown::raw(line);
        if line.op == "set" {
            // The old value is this device's, not the sender's.
            let old = current_value(conn, line).unwrap_or(Value::Null);
            shown.old_raw = old.to_string();
            shown.old = Shown::raw(&Line { new: old, ..line.clone() }).new;
        }
        return Ok(shown);
    }
    let task = db::task(conn, &line.entity_id)?;
    let old = to_map(&task).remove(&line.field).unwrap_or(Value::Null);
    let text = |value: &Value| -> String {
        let id = value.as_str().unwrap_or_default();
        match line.field.as_str() {
            "lane_id" => db::lane(conn, id).map(|lane| lane.name).unwrap_or_default(),
            "module_id" => db::module(conn, id).map(|module| module.name).unwrap_or_default(),
            "cycle_id" => db::cycle(conn, id).map(|cycle| cycle.name).unwrap_or_default(),
            "priority" => {
                serde_json::from_value::<Priority>(value.clone()).map(|p| p.display().to_string()).unwrap_or_default()
            }
            "kind" => {
                serde_json::from_value::<TaskKind>(value.clone()).map(|k| k.display().to_string()).unwrap_or_default()
            }
            "label_ids" => {
                let ids: Vec<String> = serde_json::from_value(value.clone()).unwrap_or_default();
                let mut names: Vec<String> =
                    ids.iter().filter_map(|id| db::label(conn, id).ok().map(|label| label.name)).collect();
                names.sort();
                names.join(", ")
            }
            _ => match value {
                Value::Null => String::new(),
                Value::String(text) => text.clone(),
                other => other.to_string(),
            },
        }
    };
    let field = match line.field.as_str() {
        "lane_id" => "status",
        "kind" => "type",
        "due_date" => "due date",
        "module_id" => "module",
        "cycle_id" => "cycle",
        "label_ids" => "labels",
        "commit_id" => "commit ID",
        "commit_date" => "commit date",
        other => other,
    };
    let old = if line.field == "label_ids" { json!(task.label_ids) } else { old };
    Ok(Shown {
        field: field.into(),
        old: text(&old),
        new: text(&line.new),
        old_raw: old.to_string(),
        new_raw: line.new.to_string(),
    })
}

fn current_value(conn: &Connection, line: &Line) -> Option<Value> {
    row_map(conn, &line.entity, &line.entity_id).ok()?.remove(&line.field)
}

/// The row as it is here, in the export file's field names.
fn row_map(conn: &Connection, entity: &str, id: &str) -> Result<Map<String, Value>, CoreError> {
    Ok(match entity {
        "project" => to_map(&db::project(conn, id)?),
        "lane" => to_map(&db::lane(conn, id)?),
        "label" => to_map(&db::label(conn, id)?),
        "cycle" => to_map(&db::cycle(conn, id)?),
        "module" => to_map(&db::module(conn, id)?),
        "task" => to_map(&db::task(conn, id)?),
        "link" => to_map(&db::item_link(conn, id)?),
        "outside" => to_map(&db::outside_link(conn, id)?),
        _ => Map::new(),
    })
}

/// Keeps a History entry for an incoming change: on the task when it's a task here, otherwise in
/// `entity_change`. Field changes a task's History doesn't show (status, order, times) are left out.
pub(crate) fn record(
    conn: &Connection,
    line: &Line,
    outcome: &str,
    shown: Shown,
    reason: &str,
) -> Result<(), CoreError> {
    if QUIET.with(std::cell::Cell::get) {
        return Ok(());
    }
    if line.entity == "task" && line.op == "set" && ["status", "completed_at"].contains(&line.field.as_str()) {
        return Ok(());
    }
    let task_here = line.entity == "task" && exists(conn, "task", &line.entity_id)?;
    if task_here {
        conn.prepare_cached(
            "INSERT INTO task_change (task_id, at, field, old_value, new_value, actor, device, clock, origin, outcome,
                                      old_raw, new_raw, reason)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )?
        .execute(params![
            line.entity_id,
            line.at,
            shown.field,
            shown.old,
            shown.new,
            line.actor,
            line.device,
            line.clock,
            line.id,
            outcome,
            shown.old_raw,
            shown.new_raw,
            reason
        ])?;
        return Ok(());
    }
    conn.prepare_cached(
        "INSERT INTO entity_change (entity, entity_id, project_id, at, field, old_value, new_value, actor, device, clock,
                                    origin, outcome, old_raw, new_raw, reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
    )?
    .execute(params![
        line.entity,
        line.entity_id,
        line.project_id,
        line.at,
        shown.field,
        shown.old,
        shown.new,
        line.actor,
        line.device,
        line.clock,
        line.id,
        outcome,
        shown.old_raw,
        shown.new_raw,
        reason
    ])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::store::{IN_MEMORY, ProjectStore};

    fn store() -> Arc<ProjectStore> {
        ProjectStore::open(IN_MEMORY.into()).unwrap()
    }

    /// Sends what `from` has that `to` didn't make, the way a sync connector would.
    fn sync(from: &ProjectStore, to: &ProjectStore) -> Summary {
        let lines = from.changes_for(0, 100_000, &to.device().unwrap(), "").unwrap();
        to.apply_changes(&lines).unwrap()
    }

    fn lane(store: &ProjectStore, project: &Project, status: TaskStatus) -> Lane {
        store.lanes(project.id.clone()).unwrap().into_iter().find(|lane| lane.status == status).unwrap()
    }

    /// The next edit's clock is past every clock either store has given.
    fn tick() {
        std::thread::sleep(std::time::Duration::from_millis(3));
    }

    fn history(store: &ProjectStore, task_id: &str) -> Vec<(String, String, String, String)> {
        let connection = crate::db::tests_connection(store);
        let mut statement = connection
            .prepare("SELECT field, new_value, outcome, reason FROM task_change WHERE task_id = ?1 ORDER BY seq")
            .unwrap();
        statement
            .query_map([task_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    #[test]
    fn module_archive_changes_sync_and_can_be_restored() {
        let (source, copy) = (store(), store());
        let project = source.create_project("Website".into()).unwrap();
        let module = source.create_module(project.id.clone(), "Launch".into(), String::new()).unwrap();
        sync(&source, &copy);

        source.set_module_archived(module.id.clone(), true).unwrap();
        sync(&source, &copy);
        assert!(copy.modules(project.id.clone()).unwrap()[0].archived);
        let archived: i64 = copy
            .connection()
            .query_row("SELECT seq FROM entity_change WHERE entity = 'module' AND field = 'archived'", [], |row| {
                row.get(0)
            })
            .unwrap();

        source.set_module_archived(module.id, false).unwrap();
        sync(&source, &copy);
        assert!(!copy.modules(project.id.clone()).unwrap()[0].archived);

        copy.restore_change(format!("e{archived}")).unwrap();
        assert!(copy.modules(project.id).unwrap()[0].archived);
    }

    #[test]
    fn a_second_device_gets_everything_once_and_sends_nothing_back() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let bug = a.create_label(project.id.clone(), "Bug".into(), "red".into()).unwrap();
        let module = a.create_module(project.id.clone(), "Launch".into(), String::new()).unwrap();
        let mut task = a.create_task(lane(&a, &project, TaskStatus::Todo).id, "Ship".into(), false).unwrap();
        task.priority = Priority::High;
        task.module_id = Some(module.id.clone());
        let task = a.update_task(task).unwrap();
        a.set_task_labels(task.id.clone(), vec![bug.id.clone()]).unwrap();
        a.move_task(task.id.clone(), lane(&a, &project, TaskStatus::Doing).id, 0).unwrap();
        a.pin_item(PinKind::Task, task.id.clone()).unwrap();

        let first = sync(&a, &b);
        assert_eq!((first.refused, first.older), (0, 0), "{first:?}");
        assert!(first.applied > 10);
        let copied = b.tasks(project.id.clone()).unwrap().remove(0);
        let original = a.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!(copied, original);
        assert_eq!(b.pins(project.id.clone()).unwrap().len(), 1);
        assert_eq!(b.labels(project.id.clone()).unwrap()[0].name, "Bug");
        let entries = history(&b, &task.id);
        assert!(
            entries.iter().any(|(field, new, outcome, _)| field == "created" && new == "To Do" && outcome == "applied")
        );
        assert!(entries.iter().any(|(field, new, _, _)| field == "status" && new == "In Progress"));
        assert!(entries.iter().any(|(field, new, _, _)| field == "labels" && new == "Bug"));

        // Again: nothing new. Back: B's feed has only A's own changes, which it leaves out.
        let again = sync(&a, &b);
        assert_eq!((again.applied, again.skipped), (0, first.applied), "{again:?}");
        assert_eq!(sync(&b, &a), Summary::default());
    }

    #[test]
    fn the_newest_edit_wins_on_both_devices_and_the_other_is_kept() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let task = a.create_task(lane(&a, &project, TaskStatus::Todo).id, "Ship".into(), false).unwrap();
        sync(&a, &b);

        tick();
        a.update_task(TaskItem { title: "From A".into(), ..a.tasks(project.id.clone()).unwrap().remove(0) }).unwrap();
        tick();
        b.update_task(TaskItem { title: "From B".into(), ..b.tasks(project.id.clone()).unwrap().remove(0) }).unwrap();

        let to_b = sync(&a, &b);
        assert_eq!((to_b.applied, to_b.older), (0, 1), "{to_b:?}");
        let to_a = sync(&b, &a);
        assert_eq!(to_a.applied, 1, "{to_a:?}");
        for store in [&a, &b] {
            assert_eq!(store.tasks(project.id.clone()).unwrap()[0].title, "From B");
        }
        // B keeps A's losing title, to restore; A keeps its own edit and shows B's as applied.
        assert!(history(&b, &task.id).contains(&("title".into(), "From A".into(), "older".into(), String::new())));
        assert!(
            history(&a, &task.id)
                .iter()
                .any(|(field, new, outcome, _)| { field == "title" && new == "From B" && outcome == "applied" })
        );

        // History as the apps and `openboard show` read it says which one wasn't applied.
        let kept = b.task_history(task.id.clone()).unwrap();
        assert!(kept.iter().any(|change| change.new_value == "From A" && change.outcome == "older"));
        assert!(kept.iter().any(|change| change.new_value == "From B" && change.outcome.is_empty()));

        // A later local title edit doesn't fold into the incoming entry.
        tick();
        a.update_task(TaskItem { title: "Mine".into(), ..a.tasks(project.id.clone()).unwrap().remove(0) }).unwrap();
        let titles: Vec<_> = history(&a, &task.id).into_iter().filter(|entry| entry.0 == "title").collect();
        assert_eq!(titles.last().unwrap().1, "Mine");
        assert!(titles.iter().any(|entry| entry.1 == "From B"));
    }

    #[test]
    fn a_change_that_breaks_a_rule_is_refused_and_kept_with_the_reason() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let other = a.create_project("Other".into()).unwrap();
        let task = a.create_task(lane(&a, &project, TaskStatus::Todo).id, "Ship".into(), false).unwrap();
        sync(&a, &b);

        let device = a.device().unwrap();
        let clock = |wall: i64| Clock { wall, counter: 0, device: device.clone() }.to_string();
        let now = crate::db::now_millis() + 10;
        let line = |id: &str, field: &str, new: Value, wall: i64| {
            json!({ "id": id, "clock": clock(wall), "at": wall, "device": device, "actor": "test",
                    "entity": "task", "entity_id": task.id, "project_id": project.id,
                    "op": "set", "field": field, "new": new })
        };
        let wrong_lane = lane(&a, &other, TaskStatus::Todo).id;
        let summary = b
            .apply_changes(&[
                line(&format!("{device}:9001"), "lane_id", json!(wrong_lane), now),
                line(&format!("{device}:9002"), "title", json!(""), now + 1),
                line(&format!("{device}:9003"), "priority", json!("sky-high"), now + 2),
                line(&format!("{device}:9004"), "title", json!("Too late"), now + crate::clock::MAX_AHEAD_MS * 2),
                json!("not a change"),
                line(&format!("{device}:9005"), "title", json!("Fine"), now + 3),
            ])
            .unwrap();
        assert_eq!((summary.applied, summary.refused), (1, 5), "{summary:?}");
        assert!(summary.refusals[0].reason.contains("another project"), "{summary:?}");
        let kept = b.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!((kept.title.as_str(), &kept.lane_id), ("Fine", &task.lane_id));
        let refused: Vec<_> =
            history(&b, &task.id).into_iter().filter(|(_, _, outcome, _)| outcome == "refused").collect();
        assert_eq!(refused.len(), 4, "{refused:?}");
        assert!(refused.iter().all(|(_, _, _, reason)| !reason.is_empty()));
    }

    #[test]
    fn a_delete_from_another_device_archives_and_an_edit_after_it_wins() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let gone = a.create_task(todo.clone(), "Gone".into(), false).unwrap();
        let kept = a.create_task(todo, "Kept".into(), false).unwrap();
        sync(&a, &b);

        tick();
        a.delete_task(gone.id.clone()).unwrap();
        a.delete_task(kept.id.clone()).unwrap();
        tick();
        // B edits one of them after A deleted it.
        b.update_task(TaskItem { title: "Still needed".into(), ..crate::db::tests_task(&b, &kept.id) }).unwrap();

        let summary = sync(&a, &b);
        assert_eq!((summary.applied, summary.older), (1, 1), "{summary:?}");
        let archived = b.archived_tasks(project.id.clone()).unwrap();
        assert_eq!(archived.len(), 1);
        assert_eq!(archived[0].id, gone.id);
        assert!(history(&b, &gone.id).iter().any(|(field, _, _, reason)| field == "deleted" && !reason.is_empty()));
        assert_eq!(b.tasks(project.id.clone()).unwrap()[0].title, "Still needed");
    }

    #[test]
    fn an_edit_after_a_delete_here_brings_the_item_back_and_each_field_keeps_its_newest() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let task = a.create_task(todo, "Fix it".into(), false).unwrap();
        sync(&a, &b);

        tick();
        a.delete_task(task.id.clone()).unwrap();
        tick();
        // B edits the title and notes after A's delete.
        b.update_task(TaskItem {
            title: "Fix it for real".into(),
            notes: "Still needed".into(),
            ..crate::db::tests_task(&b, &task.id)
        })
        .unwrap();

        let summary = sync(&b, &a);
        assert_eq!((summary.refused, summary.applied), (0, 2), "{summary:?}");
        sync(&a, &b);
        for store in [&a, &b] {
            let tasks = store.tasks(project.id.clone()).unwrap();
            assert_eq!(tasks.len(), 1);
            assert_eq!((tasks[0].title.as_str(), tasks[0].notes.as_str()), ("Fix it for real", "Still needed"));
            assert_eq!(tasks[0].number, task.number);
        }
        assert!(history(&a, &task.id).iter().any(|(field, ..)| field == "created"));
    }

    #[test]
    fn an_edit_older_than_the_delete_here_leaves_the_item_deleted() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let task = a.create_task(todo, "Gone".into(), false).unwrap();
        sync(&a, &b);

        tick();
        b.update_task(TaskItem { title: "Edited first".into(), ..crate::db::tests_task(&b, &task.id) }).unwrap();
        tick();
        a.delete_task(task.id.clone()).unwrap();

        let summary = sync(&b, &a);
        assert_eq!(summary.applied, 0, "{summary:?}");
        assert!(a.tasks(project.id.clone()).unwrap().is_empty());
        assert!(a.archived_tasks(project.id.clone()).unwrap().is_empty());
    }

    #[test]
    fn a_delete_after_an_edit_wins_on_both_devices() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let task = a.create_task(todo, "Doomed".into(), false).unwrap();
        sync(&a, &b);

        tick();
        a.update_task(TaskItem { title: "Edited".into(), ..crate::db::tests_task(&a, &task.id) }).unwrap();
        tick();
        b.delete_task(task.id.clone()).unwrap();

        sync(&b, &a);
        sync(&a, &b);
        // B dropped it; A keeps it only as archived, out of the board, like any delete from elsewhere.
        assert!(a.tasks(project.id.clone()).unwrap().is_empty());
        assert_eq!(a.archived_tasks(project.id.clone()).unwrap().len(), 1);
        assert!(b.tasks(project.id.clone()).unwrap().is_empty());
        assert!(b.archived_tasks(project.id.clone()).unwrap().is_empty());
    }

    #[test]
    fn outside_links_and_their_agreed_values_reach_other_devices() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let first = a.create_task(todo.clone(), "First".into(), false).unwrap();
        let second = a.create_task(todo, "Second".into(), false).unwrap();
        a.connect_task(first.id.clone(), "github".into(), "o/r#1".into(), "https://x/1".into()).unwrap();
        a.set_outside_state(first.id.clone(), "github".into(), r#"{"title":"First"}"#.into()).unwrap();
        let summary = sync(&a, &b);
        assert_eq!(summary.refused, 0, "{summary:?}");
        assert_eq!(b.outside_links(None, None).unwrap(), a.outside_links(None, None).unwrap());

        // The same outside item tied to another task on each device: the second to arrive is refused.
        tick();
        b.connect_task(second.id.clone(), "github".into(), "o/r#2".into(), String::new()).unwrap();
        a.connect_task(first.id.clone(), "github".into(), "o/r#2".into(), String::new()).unwrap();
        tick();
        let summary = sync(&b, &a);
        assert_eq!(summary.refused, 1, "{summary:?}");

        tick();
        a.disconnect_task(first.id.clone(), "github".into()).unwrap();
        sync(&a, &b);
        assert!(b.outside_links(Some(first.id.clone()), None).unwrap().is_empty());
    }

    #[test]
    fn links_sync_both_ways_and_a_loop_is_refused() {
        use crate::model::LinkKind;
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let first = a.create_task(todo.clone(), "First".into(), false).unwrap();
        let second = a.create_task(todo, "Second".into(), false).unwrap();
        let blocks = a.create_item_link(first.id.clone(), LinkKind::Blocks, Some(second.id.clone()), None).unwrap();
        a.create_item_link(first.id.clone(), LinkKind::Evidence, None, Some("https://example.com".into())).unwrap();
        let summary = sync(&a, &b);
        assert_eq!(summary.refused, 0, "{summary:?}");
        assert_eq!(b.item_links(None).unwrap().len(), 2);
        assert_eq!(b.blocked_task_ids(Some(project.id.clone())).unwrap(), std::slice::from_ref(&second.id));

        // Each device adds the other half of a loop; the second one to arrive is refused.
        tick();
        b.delete_item_link(blocks.id.clone()).unwrap();
        b.create_item_link(second.id.clone(), LinkKind::Blocks, Some(first.id.clone()), None).unwrap();
        tick();
        let summary = sync(&b, &a);
        assert_eq!(summary.refused, 0, "{summary:?}");
        let links = a.item_links(Some(first.id.clone())).unwrap();
        assert!(links.iter().all(|link| link.id != blocks.id), "the delete came over");
        assert_eq!(a.blocked_task_ids(Some(project.id.clone())).unwrap(), std::slice::from_ref(&first.id));

        let c = store();
        sync(&a, &c);
        let device = a.device().unwrap();
        let clock = crate::clock::Clock { wall: crate::db::now_millis() + 10, counter: 0, device: device.clone() };
        let loop_back = json!({ "id": format!("{device}:9001"), "clock": clock.to_string(), "at": clock.wall,
            "device": device, "actor": "test", "entity": "link", "entity_id": "loop", "project_id": project.id,
            "op": "create", "new": { "id": "loop", "source_item": first.id, "kind": "blocks",
            "target_item": second.id, "target_ref": null, "created_at": 1 } });
        let summary = c.apply_changes(&[loop_back]).unwrap();
        assert_eq!(summary.refused, 1, "{summary:?}");
        assert!(summary.refusals[0].reason.contains("cycle"), "{summary:?}");
    }

    #[test]
    fn the_same_number_made_on_two_devices_ends_up_apart_on_both() {
        let (a, b) = (store(), store());
        let project = a.create_project("Web".into()).unwrap();
        sync(&a, &b);
        let todo = lane(&a, &project, TaskStatus::Todo).id;
        let from_a = a.create_task(todo.clone(), "From A".into(), false).unwrap();
        tick();
        let from_b = b.create_task(todo, "From B".into(), false).unwrap();
        assert_eq!(from_a.number, from_b.number);

        let to_b = sync(&a, &b);
        assert_eq!(to_b.renumbered, 1, "{to_b:?}");
        sync(&b, &a);
        sync(&a, &b);
        let numbers = |store: &ProjectStore| {
            let mut tasks = store.tasks(project.id.clone()).unwrap();
            tasks.sort_by(|x, y| x.title.cmp(&y.title));
            tasks.into_iter().map(|task| (task.title, task.number)).collect::<Vec<_>>()
        };
        assert_eq!(numbers(&a), numbers(&b));
        let both = numbers(&a);
        assert_ne!(both[0].1, both[1].1, "{both:?}");
        // The one made first keeps its number.
        assert_eq!(both[0], ("From A".to_string(), from_a.number));
        assert!(
            history(&b, &from_b.id).iter().any(|(field, _, outcome, _)| field == "number" && outcome == "renumbered")
        );
    }
}
