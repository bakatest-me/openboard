use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use rusqlite::{Connection, TransactionBehavior};
use serde_json::json;

use crate::db;
use crate::error::CoreError;
use crate::model::{
    AgentSession, Cycle, ItemLink, Lane, LinkKind, Module, NewProject, OutsideLink, PROJECT_COLORS, Pin, PinKind,
    Priority, Project, SwimlaneMove, TaskChange, TaskItem, TaskKind, TaskLabel, TaskStatus, normalize_agent,
    normalize_claim_key, normalized_key, normalized_theme_colors, required_text, suggested_key, validate_cycle_dates,
    validate_date,
};
use crate::search::{SearchIndex, SearchResults};
use crate::transfer::{self, ImportMode, ImportSummary};

pub const IN_MEMORY: &str = ":memory:";

#[derive(uniffi::Object)]
pub struct ProjectStore {
    connection: Mutex<Connection>,
    search_index: Mutex<SearchIndex>,
    actor: Mutex<String>,
}

#[uniffi::export]
impl ProjectStore {
    #[uniffi::constructor]
    pub fn open(path: String) -> Result<Arc<Self>, CoreError> {
        let mut connection = if path == IN_MEMORY {
            Connection::open_in_memory()?
        } else {
            if let Some(parent) = Path::new(&path).parent() {
                std::fs::create_dir_all(parent)?;
            }
            Connection::open(&path)?
        };
        // Agents run as their own processes on the same file. Every write transaction takes the
        // write lock when it begins, so what it reads can't change under it before it commits.
        connection.set_transaction_behavior(TransactionBehavior::Immediate);
        db::prepare(&connection)?;
        Ok(Arc::new(Self {
            connection: Mutex::new(connection),
            search_index: Mutex::default(),
            actor: Mutex::new(String::new()),
        }))
    }

    pub fn projects(&self, include_archived: bool) -> Result<Vec<Project>, CoreError> {
        db::projects(&self.connection(), include_archived)
    }

    pub fn create_project(&self, name: String) -> Result<Project, CoreError> {
        self.create_project_from(NewProject::named(name))
    }

    pub fn create_project_from(&self, draft: NewProject) -> Result<Project, CoreError> {
        let name = required_text(&draft.name, "Project name")?;
        let theme_colors = normalized_theme_colors(&draft.theme_colors)?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let id = db::new_id();
        let key = if draft.key.trim().is_empty() {
            db::unique_key(&transaction, &suggested_key(&name), &id)?
        } else {
            let key = normalized_key(&draft.key)?;
            if db::key_is_taken(&transaction, &key, &id)? {
                return Err(CoreError::invalid(format!("Another project already uses the key {key}.")));
            }
            key
        };
        let icon = draft.icon.trim();
        let color = draft.color.trim();
        let project = Project {
            key,
            // An empty icon is no icon (a dot), as with `update_project`.
            icon: icon.to_string(),
            color: if color.is_empty() {
                PROJECT_COLORS[db::project_count(&transaction)? % PROJECT_COLORS.len()].to_string()
            } else {
                color.to_string()
            },
            id,
            name,
            notes: String::new(),
            archived: false,
            sort_order: db::next_project_order(&transaction)?,
            created_at: db::now_millis(),
            theme_colors,
            theme_mode: draft.theme_mode,
            theme_intensity: draft.theme_intensity.clamp(0, 100),
            theme_grain: draft.theme_grain.clamp(0, 100),
        };
        db::upsert_project(&transaction, &project)?;
        db::insert_default_lanes(&transaction, &project.id)?;
        transaction.commit()?;
        Ok(project)
    }

    /// The key a new project with this name would get, for the New Project form's preview.
    pub fn suggest_project_key(&self, name: String) -> Result<String, CoreError> {
        db::unique_key(&self.connection(), &suggested_key(&name), "")
    }

    pub fn rename_project(&self, id: String, name: String) -> Result<Project, CoreError> {
        let name = required_text(&name, "Project name")?;
        let connection = self.connection();
        let project = Project { name, ..db::project(&connection, &id)? };
        db::upsert_project(&connection, &project)?;
        Ok(project)
    }

    /// Saves name, notes, key, icon, color, and theme. The key must be unique; existing task ids
    /// follow it. Theme intensity and grain are clamped to 0...100.
    pub fn update_project(&self, project: Project) -> Result<Project, CoreError> {
        updated_project(&self.connection(), project)
    }

    /// Saves the Project Settings sheet in one transaction: the project, its labels as edited, a
    /// label typed but not yet added (an empty name adds none), and its linked Git repository (none
    /// unlinks it). Nothing is written unless all of it is valid, so a refused key doesn't leave
    /// renamed labels or a new link behind.
    pub fn save_project_settings(
        &self,
        project: Project,
        labels: Vec<TaskLabel>,
        new_label_name: String,
        new_label_color: String,
        repository: Option<String>,
    ) -> Result<Project, CoreError> {
        let repository = repository_path(repository)?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let saved = updated_project(&transaction, project)?;
        for label in labels {
            if db::label(&transaction, &label.id)?.project_id != saved.id {
                return Err(CoreError::invalid("A label can only be saved with its own project."));
            }
            updated_label(&transaction, label)?;
        }
        if !new_label_name.trim().is_empty() {
            new_label(&transaction, saved.id.clone(), &new_label_name, new_label_color)?;
        }
        linked_repository(&transaction, &saved.id, repository)?;
        transaction.commit()?;
        Ok(saved)
    }

    /// Moves an active project to `index` among the active projects. Archived projects keep
    /// their place after them.
    pub fn move_project(&self, id: String, index: u32) -> Result<Vec<Project>, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let project = db::project(&transaction, &id)?;
        if project.archived {
            return Err(CoreError::invalid("Archived projects are not in the sidebar."));
        }
        let (archived, mut active): (Vec<Project>, Vec<Project>) =
            db::projects(&transaction, true)?.into_iter().partition(|project| project.archived);
        active.retain(|other| other.id != id);
        active.insert((index as usize).min(active.len()), project);
        let order: Vec<String> = active.into_iter().chain(archived).map(|project| project.id).collect();
        db::set_project_order(&transaction, &order)?;
        let projects = db::projects(&transaction, false)?;
        transaction.commit()?;
        Ok(projects)
    }

    pub fn labels(&self, project_id: String) -> Result<Vec<TaskLabel>, CoreError> {
        db::labels(&self.connection(), &project_id)
    }

    pub fn create_label(&self, project_id: String, name: String, color: String) -> Result<TaskLabel, CoreError> {
        new_label(&self.connection(), project_id, &name, color)
    }

    /// Saves a label's name and color.
    pub fn update_label(&self, label: TaskLabel) -> Result<TaskLabel, CoreError> {
        updated_label(&self.connection(), label)
    }

    pub fn delete_label(&self, id: String) -> Result<(), CoreError> {
        let deleted = db::delete_row(&self.connection(), "label", &id)?;
        if deleted == 0 {
            return Err(CoreError::not_found(&id));
        }
        Ok(())
    }

    /// Replaces the task's labels. Every label must belong to the task's project.
    pub fn set_task_labels(&self, task_id: String, label_ids: Vec<String>) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let updated = set_task_labels_in_tx(&transaction, &task_id, &label_ids, &self.current_actor())?;
        transaction.commit()?;
        Ok(updated)
    }

    pub fn set_project_archived(&self, id: String, archived: bool) -> Result<Project, CoreError> {
        let connection = self.connection();
        let project = Project { archived, ..db::project(&connection, &id)? };
        db::upsert_project(&connection, &project)?;
        Ok(project)
    }

    pub fn delete_project(&self, id: String) -> Result<(), CoreError> {
        let deleted = db::delete_row(&self.connection(), "project", &id)?;
        if deleted == 0 {
            return Err(CoreError::not_found(&id));
        }
        Ok(())
    }

    /// The project's lanes in board order; the backlog comes first.
    pub fn lanes(&self, project_id: String) -> Result<Vec<Lane>, CoreError> {
        db::lanes(&self.connection(), &project_id)
    }

    /// Adds a board lane. Lanes that are not Done go in front of the first Done lane.
    pub fn create_lane(&self, project_id: String, name: String, status: TaskStatus) -> Result<Lane, CoreError> {
        let name = required_text(&name, "Lane name")?;
        if status == TaskStatus::Backlog {
            return Err(CoreError::invalid("A project has a single backlog."));
        }
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        if !db::project_exists(&transaction, &project_id)? {
            return Err(CoreError::not_found(&project_id));
        }
        let lanes = db::lanes(&transaction, &project_id)?;
        let position = match status {
            TaskStatus::Done => lanes.len(),
            _ => lanes.iter().position(|lane| lane.status == TaskStatus::Done).unwrap_or(lanes.len()),
        };
        let mut order: Vec<String> = lanes.into_iter().map(|lane| lane.id).collect();
        let lane = Lane { id: db::new_id(), project_id, name, status, sort_order: 0 };
        order.insert(position, lane.id.clone());
        db::upsert_lane(&transaction, &lane)?;
        db::set_lane_order(&transaction, &order)?;
        let created = db::lane(&transaction, &lane.id)?;
        transaction.commit()?;
        Ok(created)
    }

    pub fn rename_lane(&self, id: String, name: String) -> Result<Lane, CoreError> {
        let name = required_text(&name, "Lane name")?;
        let connection = self.connection();
        let lane = Lane { name, ..db::lane(&connection, &id)? };
        db::upsert_lane(&connection, &lane)?;
        Ok(lane)
    }

    /// Changes what a lane means (To Do, In Progress, Done) and updates every task in it.
    pub fn set_lane_status(&self, id: String, status: TaskStatus) -> Result<Lane, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let lane = db::lane(&transaction, &id)?;
        if lane.status == TaskStatus::Backlog || status == TaskStatus::Backlog {
            return Err(CoreError::invalid(
                "The backlog stays the backlog. Other lanes can be To Do, In Progress, or Done.",
            ));
        }
        let lane = Lane { status, ..lane };
        db::upsert_lane(&transaction, &lane)?;
        let actor = self.current_actor();
        for task_id in db::task_ids_in_lane(&transaction, &lane.id)? {
            let task = db::task(&transaction, &task_id)?.with_status(status);
            db::upsert_task(&transaction, &task)?;
            end_claim_if_finished(&transaction, &task, &actor)?;
        }
        transaction.commit()?;
        Ok(lane)
    }

    /// Moves a board lane to `index` among the board lanes (the backlog is not counted).
    pub fn move_lane(&self, id: String, index: u32) -> Result<Vec<Lane>, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let lane = db::lane(&transaction, &id)?;
        if lane.status == TaskStatus::Backlog {
            return Err(CoreError::invalid("The backlog is not on the board."));
        }
        let lanes = db::lanes(&transaction, &lane.project_id)?;
        let (backlog, board): (Vec<Lane>, Vec<Lane>) =
            lanes.into_iter().partition(|lane| lane.status == TaskStatus::Backlog);
        let mut board: Vec<String> = board.into_iter().map(|lane| lane.id).filter(|other| *other != id).collect();
        board.insert((index as usize).min(board.len()), id);
        let order: Vec<String> = backlog.into_iter().map(|lane| lane.id).chain(board).collect();
        db::set_lane_order(&transaction, &order)?;
        let lanes = db::lanes(&transaction, &lane.project_id)?;
        transaction.commit()?;
        Ok(lanes)
    }

    /// Deletes a board lane after moving its tasks to the end of `move_tasks_to`.
    pub fn delete_lane(&self, id: String, move_tasks_to: String) -> Result<(), CoreError> {
        let mut connection = self.connection();
        // Read the lanes and their tasks inside the transaction, so a task an agent moves into this
        // lane meanwhile moves out with the rest instead of going with the lane.
        let transaction = db::write(&mut connection)?;
        let lane = db::lane(&transaction, &id)?;
        if lane.status == TaskStatus::Backlog {
            return Err(CoreError::invalid("The backlog can't be deleted."));
        }
        let target = db::lane(&transaction, &move_tasks_to)?;
        if target.id == lane.id || target.project_id != lane.project_id {
            return Err(CoreError::invalid("Choose another lane in the same project for its tasks."));
        }
        let moving = db::task_ids_in_lane(&transaction, &lane.id)?;
        let order: Vec<String> =
            db::task_ids_in_lane(&transaction, &target.id)?.into_iter().chain(moving.clone()).collect();

        for task_id in &moving {
            let task = db::task(&transaction, task_id)?;
            let moved = TaskItem { lane_id: target.id.clone(), ..task }.with_status(target.status);
            db::upsert_task(&transaction, &moved)?;
            let actor = self.current_actor();
            let (from, to) = ((lane.name.as_str(), json!(lane.id)), (target.name.as_str(), json!(target.id)));
            record_raw(&transaction, task_id, "status", from, to, &actor)?;
            end_claim_if_finished(&transaction, &moved, &actor)?;
        }
        db::set_task_order(&transaction, &order)?;
        db::delete_row(&transaction, "lane", &lane.id)?;
        transaction.commit()?;
        Ok(())
    }

    /// Every task in the project, ordered within its lane.
    pub fn tasks(&self, project_id: String) -> Result<Vec<TaskItem>, CoreError> {
        db::tasks_in_project(&self.connection(), &project_id)
    }

    /// Returns a work item by id, active or archived, or `None` when absent.
    pub fn task(&self, id: String) -> Result<Option<TaskItem>, CoreError> {
        match db::task(&self.connection(), &id) {
            Ok(task) => Ok(Some(task)),
            Err(CoreError::NotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Repository paths belong to this machine and are deliberately excluded from exports.
    pub fn project_repository(&self, project_id: String) -> Result<Option<String>, CoreError> {
        let connection = self.connection();
        db::project(&connection, &project_id)?;
        let mut statement = connection.prepare("SELECT path FROM project_repository WHERE project_id = ?1")?;
        let mut rows = statement.query([project_id])?;
        Ok(rows.next()?.map(|row| row.get(0)).transpose()?)
    }

    pub fn set_project_repository(&self, project_id: String, path: Option<String>) -> Result<(), CoreError> {
        let path = repository_path(path)?;
        let connection = self.connection();
        db::project(&connection, &project_id)?;
        linked_repository(&connection, &project_id, path)
    }

    pub fn commit_details(&self, project_id: String, id: String) -> Result<crate::CommitDetails, CoreError> {
        let path = self
            .project_repository(project_id)?
            .ok_or_else(|| CoreError::invalid("Link a local Git repository in Project Settings first."))?;
        crate::git::details(&path, &id)
    }

    pub fn resolve_commit(&self, project_id: String, id: String) -> Result<crate::GitCommit, CoreError> {
        let path = self
            .project_repository(project_id)?
            .ok_or_else(|| CoreError::invalid("Link a local Git repository in Project Settings first."))?;
        crate::git::resolve(&path, id.trim())
    }

    /// Adds a task to the top or the bottom of `lane_id` and gives it the project's next number.
    pub fn create_task(&self, lane_id: String, title: String, at_top: bool) -> Result<TaskItem, CoreError> {
        let title = required_text(&title, "Task title")?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let lane = db::lane(&transaction, &lane_id)?;
        let mut order = db::task_ids_in_lane(&transaction, &lane.id)?;
        let task = TaskItem {
            id: db::new_id(),
            number: db::take_task_number(&transaction, &lane.project_id)?,
            project_id: lane.project_id,
            lane_id: lane.id,
            title,
            notes: String::new(),
            status: TaskStatus::Todo,
            priority: Priority::NoPriority,
            due_date: None,
            sort_order: 0,
            created_at: db::now_millis(),
            completed_at: None,
            commit_id: None,
            commit_date: None,
            label_ids: Vec::new(),
            kind: TaskKind::Task,
            cycle_id: None,
            module_id: None,
            archived_at: None,
            agent: String::new(),
            agent_session: AgentSession::None,
            agent_claim: String::new(),
        }
        .with_status(lane.status);
        if at_top {
            order.insert(0, task.id.clone());
        } else {
            order.push(task.id.clone());
        }
        db::upsert_task(&transaction, &task)?;
        db::set_task_order(&transaction, &order)?;
        record(&transaction, &task.id, "created", "", &lane.name, &self.current_actor())?;
        let created = db::task(&transaction, &task.id)?;
        transaction.commit()?;
        Ok(created)
    }

    /// Saves title, notes, type, priority, due date, commit metadata, cycle, and module. Lanes change through `move_task`,
    /// labels through `set_task_labels`.
    pub fn update_task(&self, task: TaskItem) -> Result<TaskItem, CoreError> {
        self.update_task_fields(task, true)
    }

    /// Like `update_task`, for an editor that started from `base`: only the fields that differ from
    /// `base` are saved, onto the task as it is now, so an edit made meanwhile elsewhere (an agent,
    /// the board, the command) to a field this editor didn't touch stays.
    pub fn update_task_from(&self, base: TaskItem, edited: TaskItem) -> Result<TaskItem, CoreError> {
        let mut handle = self.connection();
        let transaction = db::write(&mut handle)?;
        let saved = db::task(&transaction, &edited.id)?;
        // A commit id and its timestamp travel together: the editor linked another commit or it didn't.
        let commit_changed = edited.commit_id != base.commit_id || edited.commit_date != base.commit_date;
        let (commit_id, commit_date) = if commit_changed {
            (edited.commit_id, edited.commit_date)
        } else {
            (saved.commit_id.clone(), saved.commit_date.clone())
        };
        let patch = TaskItem {
            title: if edited.title != base.title { edited.title } else { saved.title.clone() },
            notes: if edited.notes != base.notes { edited.notes } else { saved.notes.clone() },
            kind: if edited.kind != base.kind { edited.kind } else { saved.kind },
            priority: if edited.priority != base.priority { edited.priority } else { saved.priority },
            due_date: if edited.due_date != base.due_date { edited.due_date } else { saved.due_date.clone() },
            commit_id,
            commit_date,
            cycle_id: if edited.cycle_id != base.cycle_id { edited.cycle_id } else { saved.cycle_id.clone() },
            module_id: if edited.module_id != base.module_id { edited.module_id } else { saved.module_id.clone() },
            ..saved.clone()
        };
        let written = write_task_edit(&transaction, &saved, patch, true, &self.current_actor())?;
        transaction.commit()?;
        Ok(written)
    }

    pub fn search(&self, query: String, limit: u32) -> Result<SearchResults, CoreError> {
        let connection = self.connection();
        self.search_index.lock().unwrap_or_else(|error| error.into_inner()).search(&connection, &query, limit)
    }

    pub fn search_tasks(&self, query: String, limit: u32) -> Result<Vec<TaskItem>, CoreError> {
        Ok(self.search(query, limit)?.tasks)
    }

    pub fn cycles(&self, project_id: String) -> Result<Vec<Cycle>, CoreError> {
        db::cycles(&self.connection(), Some(&project_id))
    }

    pub fn create_cycle(
        &self,
        project_id: String,
        name: String,
        start_date: String,
        end_date: String,
    ) -> Result<Cycle, CoreError> {
        let name = required_text(&name, "Cycle name")?;
        validate_cycle_dates(&start_date, &end_date)?;
        let connection = self.connection();
        if !db::project_exists(&connection, &project_id)? {
            return Err(CoreError::not_found(&project_id));
        }
        let cycle = Cycle {
            id: db::new_id(),
            sort_order: db::next_order(&connection, "cycle", &project_id)?,
            project_id,
            name,
            start_date,
            end_date,
        };
        db::upsert_cycle(&connection, &cycle)?;
        Ok(cycle)
    }

    /// Saves a cycle's name and dates.
    pub fn update_cycle(&self, cycle: Cycle) -> Result<Cycle, CoreError> {
        let name = required_text(&cycle.name, "Cycle name")?;
        validate_cycle_dates(&cycle.start_date, &cycle.end_date)?;
        let connection = self.connection();
        let updated = Cycle {
            name,
            start_date: cycle.start_date,
            end_date: cycle.end_date,
            ..db::cycle(&connection, &cycle.id)?
        };
        db::upsert_cycle(&connection, &updated)?;
        Ok(updated)
    }

    /// Deletes the cycle; its tasks stay and leave the cycle.
    pub fn delete_cycle(&self, id: String) -> Result<(), CoreError> {
        let deleted = db::delete_row(&self.connection(), "cycle", &id)?;
        if deleted == 0 {
            return Err(CoreError::not_found(&id));
        }
        Ok(())
    }

    pub fn modules(&self, project_id: String) -> Result<Vec<Module>, CoreError> {
        db::modules(&self.connection(), Some(&project_id))
    }

    pub fn create_module(&self, project_id: String, name: String, description: String) -> Result<Module, CoreError> {
        let name = required_text(&name, "Module name")?;
        let connection = self.connection();
        if !db::project_exists(&connection, &project_id)? {
            return Err(CoreError::not_found(&project_id));
        }
        let module = Module {
            id: db::new_id(),
            sort_order: db::next_order(&connection, "module", &project_id)?,
            project_id,
            name,
            description: description.trim().to_string(),
            archived: false,
        };
        db::upsert_module(&connection, &module)?;
        Ok(module)
    }

    /// Saves a module's name and description.
    pub fn update_module(&self, module: Module) -> Result<Module, CoreError> {
        let name = required_text(&module.name, "Module name")?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let updated = Module {
            name,
            description: module.description.trim().to_string(),
            ..db::module(&transaction, &module.id)?
        };
        db::upsert_module(&transaction, &updated)?;
        transaction.commit()?;
        Ok(updated)
    }

    /// Archives or unarchives the module without changing its task assignments or pins.
    pub fn set_module_archived(&self, id: String, archived: bool) -> Result<Module, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let module = Module { archived, ..db::module(&transaction, &id)? };
        db::upsert_module(&transaction, &module)?;
        transaction.commit()?;
        Ok(module)
    }

    /// Deletes the module; its tasks stay and leave the module.
    pub fn delete_module(&self, id: String) -> Result<(), CoreError> {
        let deleted = db::delete_row(&self.connection(), "module", &id)?;
        if deleted == 0 {
            return Err(CoreError::not_found(&id));
        }
        Ok(())
    }

    /// Puts the task at `index` in `lane_id` (counted without the task itself); its status follows the lane.
    pub fn move_task(&self, id: String, lane_id: String, index: u32) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let moved = move_task(&transaction, &id, &lane_id, index, &self.current_actor())?;
        transaction.commit()?;
        Ok(moved)
    }

    /// Atomically moves `id` to `lane_id` at `index` and applies an optional swimlane attribute change.
    pub fn move_task_to_swimlane(
        &self,
        id: String,
        lane_id: String,
        index: u32,
        swimlane: Option<SwimlaneMove>,
    ) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let actor = self.current_actor();
        let mut current = move_task(&transaction, &id, &lane_id, index, &actor)?;
        if let Some(swimlane) = swimlane {
            match swimlane {
                SwimlaneMove::Module { module_id } => {
                    if current.module_id != module_id {
                        let patch = TaskItem { module_id, ..current.clone() };
                        current = write_task_edit(&transaction, &current, patch, true, &actor)?;
                    }
                }
                SwimlaneMove::Priority { priority } => {
                    if current.priority != priority {
                        let patch = TaskItem { priority, ..current.clone() };
                        current = write_task_edit(&transaction, &current, patch, true, &actor)?;
                    }
                }
                SwimlaneMove::Label { from_label_id, to_label_id } => {
                    let next_labels = match to_label_id {
                        Some(to_id) => {
                            let mut ids: Vec<String> = current
                                .label_ids
                                .iter()
                                .filter(|existing| from_label_id.as_deref() != Some(existing.as_str()))
                                .cloned()
                                .collect();
                            if !ids.contains(&to_id) {
                                ids.push(to_id);
                            }
                            ids
                        }
                        None => Vec::new(),
                    };
                    if next_labels != current.label_ids {
                        current = set_task_labels_in_tx(&transaction, &id, &next_labels, &actor)?;
                    }
                }
            }
        }
        transaction.commit()?;
        Ok(current)
    }

    /// Moves the task to the top of the first lane with `status` in its project.
    pub fn set_task_status(&self, id: String, status: TaskStatus) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        let actor = self.current_actor();
        if task.status == status {
            // Already there; a claim left on a finished task still ends.
            let ended = end_claim_if_finished(&transaction, &task, &actor)?;
            transaction.commit()?;
            return if ended { db::task(&self.connection(), &id) } else { Ok(task) };
        }
        let lane = db::first_lane_with_status(&transaction, &task.project_id, status)?
            .ok_or_else(|| CoreError::invalid(format!("This project has no {} lane.", status.label())))?;
        let moved = move_task(&transaction, &id, &lane.id, 0, &actor)?;
        transaction.commit()?;
        Ok(moved)
    }

    pub fn delete_task(&self, id: String) -> Result<(), CoreError> {
        let deleted = db::delete_row(&self.connection(), "task", &id)?;
        if deleted == 0 {
            return Err(CoreError::not_found(&id));
        }
        Ok(())
    }

    /// The project's pins, in sidebar order.
    pub fn pins(&self, project_id: String) -> Result<Vec<Pin>, CoreError> {
        db::pins(&self.connection(), Some(&project_id))
    }

    /// Pins a task, cycle, or module to the end of its project's pins. Pinning twice keeps one pin.
    pub fn pin_item(&self, kind: PinKind, item_id: String) -> Result<Pin, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        if let Some(pin) = db::pin_for_item(&transaction, kind, &item_id)? {
            return Ok(pin);
        }
        let project_id = db::project_of_item(&transaction, kind, &item_id)?;
        let sort_order =
            db::pins(&transaction, Some(&project_id))?.iter().map(|pin| pin.sort_order + 1).max().unwrap_or(0);
        let pin = Pin { id: db::new_id(), project_id, kind, item_id, sort_order };
        db::upsert_pin(&transaction, &pin)?;
        transaction.commit()?;
        Ok(pin)
    }

    pub fn unpin_item(&self, kind: PinKind, item_id: String) -> Result<(), CoreError> {
        db::delete_pin_for_item(&self.connection(), kind, &item_id)?;
        Ok(())
    }

    /// Moves a pin to `index` among its project's pins and returns them in the new order.
    pub fn move_pin(&self, id: String, index: u32) -> Result<Vec<Pin>, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let all = db::pins(&transaction, None)?;
        let pin = all.iter().find(|pin| pin.id == id).cloned().ok_or_else(|| CoreError::not_found(&id))?;
        let mut order: Vec<String> = all
            .iter()
            .filter(|other| other.project_id == pin.project_id && other.id != id)
            .map(|other| other.id.clone())
            .collect();
        order.insert((index as usize).min(order.len()), id);
        db::set_pin_order(&transaction, &order)?;
        let pins = db::pins(&transaction, Some(&pin.project_id))?;
        transaction.commit()?;
        Ok(pins)
    }

    /// Hides a task from the board, lists, and search without deleting it. Its pins go; its history
    /// stays and notes the archive.
    pub fn archive_task(&self, id: String) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        if task.archived_at.is_some() {
            return Ok(task);
        }
        let archived = TaskItem { archived_at: Some(db::now_millis()), ..task };
        db::upsert_task(&transaction, &archived)?;
        let actor = self.current_actor();
        end_claim_if_finished(&transaction, &archived, &actor)?;
        let archived = db::task(&transaction, &id)?;
        db::delete_pin_for_item(&transaction, PinKind::Task, &id)?;
        record(&transaction, &id, "archived", "", "", &actor)?;
        transaction.commit()?;
        Ok(archived)
    }

    /// Puts an archived task back on the board, in the lane it left.
    pub fn restore_task(&self, id: String) -> Result<TaskItem, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        if task.archived_at.is_none() {
            return Ok(task);
        }
        let restored = TaskItem { archived_at: None, ..task };
        db::upsert_task(&transaction, &restored)?;
        record(&transaction, &id, "restored", "", "", &self.current_actor())?;
        transaction.commit()?;
        Ok(restored)
    }

    /// Gives the task to `agent` (`claude`, `codex`): its session becomes working and, unless it already
    /// sits in an In Progress lane, it moves to the top of the first one. Refused for an archived or
    /// done task, and while another agent holds it (working or blocked) unless `force` is set, for a
    /// claim an agent left behind. Claiming a task the same agent holds changes nothing.
    ///
    /// Each agent runs in its own process with its own connection, so the check and the write happen
    /// in one `BEGIN IMMEDIATE` transaction: it takes the file's write lock before reading, and a
    /// second claim waits for the first to commit, then sees it.
    ///
    /// A claim belongs to one agent session, not to a name: the claim gets a key, returned in
    /// `agent_claim` to the session that made it (`claim`, when given, is the key to use or to resume
    /// with). Claiming a task held under the same name but another key is refused like any other
    /// agent's claim, so two sessions both named `claude` can't both take it. Claiming it again with
    /// its own key sets it back to working in In Progress.
    pub fn claim_task(
        &self,
        id: String,
        agent: String,
        claim: Option<String>,
        force: bool,
    ) -> Result<TaskItem, CoreError> {
        let agent = normalize_agent(&agent)?;
        let claim = claim.map(|key| normalize_claim_key(&key)).transpose()?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        let name = task_name(&transaction, &task);
        if task.archived_at.is_some() {
            return Err(CoreError::invalid(format!("{name} is archived. Restore it before claiming it.")));
        }
        if task.status == TaskStatus::Done {
            return Err(CoreError::invalid(format!("{name} is done. Move it back to a lane before claiming it.")));
        }
        let own = task.agent_session.holds() && task.agent == agent && holds_key(&task, claim.as_deref());
        if task.agent_session.holds() && !own && !force {
            let holder = if task.agent == agent { format!("another {agent} session") } else { task.agent.clone() };
            return Err(CoreError::invalid(format!(
                "{name} is held by {holder} ({}). Pick another task, or pass force to take it over.",
                task.agent_session.as_str()
            )));
        }
        if own && task.agent_session == AgentSession::Working && task.status == TaskStatus::Doing {
            return Ok(task);
        }
        let key = match (own, claim) {
            (true, _) if !task.agent_claim.is_empty() => task.agent_claim.clone(),
            (_, Some(key)) => key,
            _ => db::new_id(),
        };
        let actor = self.current_actor();
        set_agent(&transaction, &task, &agent, AgentSession::Working, &key, &actor)?;
        if task.status != TaskStatus::Doing {
            let lane = db::first_lane_with_status(&transaction, &task.project_id, TaskStatus::Doing)?
                .ok_or_else(|| CoreError::invalid(format!("{name}'s project has no In Progress lane.")))?;
            move_task(&transaction, &id, &lane.id, 0, &actor)?;
        }
        let claimed = db::task(&transaction, &id)?;
        transaction.commit()?;
        Ok(claimed)
    }

    /// Hands the task back: its session becomes idle, so any agent can claim it, and `agent` stays to
    /// show who had it last. With `agent` and `claim`, only that agent's claim, and that session's,
    /// is released; without them (the app, a person), any claim is. The task stays in its lane.
    /// Releasing a task nobody holds changes nothing.
    pub fn release_task(
        &self,
        id: String,
        agent: Option<String>,
        claim: Option<String>,
    ) -> Result<TaskItem, CoreError> {
        let agent = agent.map(|agent| normalize_agent(&agent)).transpose()?;
        let claim = claim.map(|key| normalize_claim_key(&key)).transpose()?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        if !task.agent_session.holds() {
            return Ok(task);
        }
        check_holder(&transaction, &task, agent.as_deref(), claim.as_deref())?;
        set_agent(&transaction, &task, &task.agent.clone(), AgentSession::Idle, "", &self.current_actor())?;
        let released = db::task(&transaction, &id)?;
        transaction.commit()?;
        Ok(released)
    }

    /// Marks a held task blocked, or working again, keeping the agent that holds it. With `agent` and
    /// `claim`, only that session's claim changes, so one agent can't mark another's work.
    pub fn set_agent_session(
        &self,
        id: String,
        session: AgentSession,
        agent: Option<String>,
        claim: Option<String>,
    ) -> Result<TaskItem, CoreError> {
        if !session.holds() {
            return Err(CoreError::invalid("Only working or blocked can be set; release a task to hand it back."));
        }
        let agent = agent.map(|agent| normalize_agent(&agent)).transpose()?;
        let claim = claim.map(|key| normalize_claim_key(&key)).transpose()?;
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let task = db::task(&transaction, &id)?;
        if !task.agent_session.holds() {
            let name = task_name(&transaction, &task);
            return Err(CoreError::invalid(format!("No agent holds {name}. Claim it first.")));
        }
        check_holder(&transaction, &task, agent.as_deref(), claim.as_deref())?;
        if task.agent_session != session {
            set_agent(
                &transaction,
                &task,
                &task.agent.clone(),
                session,
                &task.agent_claim.clone(),
                &self.current_actor(),
            )?;
        }
        let saved = db::task(&transaction, &id)?;
        transaction.commit()?;
        Ok(saved)
    }

    /// The project's archived tasks, most recently archived first.
    pub fn archived_tasks(&self, project_id: String) -> Result<Vec<TaskItem>, CoreError> {
        db::archived_tasks_in_project(&self.connection(), &project_id)
    }

    /// The task's changes, newest first.
    pub fn task_history(&self, task_id: String) -> Result<Vec<TaskChange>, CoreError> {
        db::task_changes(&self.connection(), Some(&task_id))
    }

    /// Brings back the value a History entry set, as a new edit here: `t<seq>` for a task's entry
    /// (`TaskChange::seq`), `e<seq>` for one of a project, lane, label, cycle, module, or pin. It gets
    /// a new clock, so it wins over what other devices have and syncs out like any edit.
    pub fn restore_change(&self, change: String) -> Result<(), CoreError> {
        crate::restore::restore(self, &change)
    }

    /// Links involving `task_id` (as source or target), or every link in the store when `None`.
    pub fn item_links(&self, task_id: Option<String>) -> Result<Vec<ItemLink>, CoreError> {
        db::item_links(&self.connection(), task_id.as_deref())
    }

    /// Creates a link from `source_item` to `target_item` (`blocks` or `relates`) or `target_ref` (`evidence`).
    /// Refuses self-links, duplicates, and `blocks` cycles.
    pub fn create_item_link(
        &self,
        source_item: String,
        kind: LinkKind,
        target_item: Option<String>,
        target_ref: Option<String>,
    ) -> Result<ItemLink, CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        db::task(&transaction, &source_item)?;

        let (target_item, target_ref, label) = match kind {
            LinkKind::Blocks | LinkKind::Relates => {
                if target_ref.as_deref().is_some_and(|r| !r.trim().is_empty()) {
                    return Err(CoreError::invalid(format!(
                        "A '{}' link points to a work item, not a URL or path.",
                        kind.as_str()
                    )));
                }
                let target_id = target_item
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| CoreError::invalid("A target work item is required."))?;
                if target_id == source_item {
                    return Err(CoreError::invalid("A work item cannot link to itself."));
                }
                let target = db::task(&transaction, &target_id)?;
                if db::item_link_exists(&transaction, &source_item, kind, Some(&target_id), None)? {
                    return Err(CoreError::invalid("That link already exists."));
                }
                if kind == LinkKind::Blocks && creates_blocks_cycle(&transaction, &source_item, &target_id)? {
                    return Err(CoreError::invalid("That link would create a blocking cycle."));
                }
                let label = format!("{} {}", kind.as_str(), task_key(&transaction, &target));
                (Some(target_id), None, label)
            }
            LinkKind::Evidence => {
                if target_item.as_deref().is_some_and(|id| !id.trim().is_empty()) {
                    return Err(CoreError::invalid("An 'evidence' link takes a URL or file path, not a work item."));
                }
                let reference = required_text(target_ref.as_deref().unwrap_or(""), "Evidence reference")?;
                if db::item_link_exists(&transaction, &source_item, kind, None, Some(&reference))? {
                    return Err(CoreError::invalid("That link already exists."));
                }
                let label = format!("evidence {reference}");
                (None, Some(reference), label)
            }
        };

        let link = ItemLink {
            id: db::new_id(),
            source_item: source_item.clone(),
            kind,
            target_item,
            target_ref,
            created_at: db::now_millis(),
        };
        db::upsert_item_link(&transaction, &link)?;
        record(&transaction, &source_item, "links", "", &label, &self.current_actor())?;
        transaction.commit()?;
        Ok(link)
    }

    /// Removes a link by id and notes it in the source task's history.
    pub fn delete_item_link(&self, id: String) -> Result<(), CoreError> {
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        let link = db::item_link(&transaction, &id)?;
        let label = match link.kind {
            LinkKind::Blocks | LinkKind::Relates => {
                let target = link
                    .target_item
                    .as_deref()
                    .and_then(|tid| db::task(&transaction, tid).ok())
                    .map(|t| task_key(&transaction, &t))
                    .unwrap_or_default();
                format!("{} {target}", link.kind.as_str())
            }
            LinkKind::Evidence => format!("evidence {}", link.target_ref.as_deref().unwrap_or("")),
        };
        db::delete_item_link(&transaction, &id)?;
        record(&transaction, &link.source_item, "links", &label, "", &self.current_actor())?;
        transaction.commit()?;
        Ok(())
    }

    /// Open (non-done, non-archived) task ids that have an unfinished, unarchived `blocks` source.
    pub fn blocked_task_ids(&self, project_id: Option<String>) -> Result<Vec<String>, CoreError> {
        db::blocked_task_ids(&self.connection(), project_id.as_deref())
    }

    /// Links to items outside OpenBoard: of one task, of one connector, or all of them.
    pub fn outside_links(
        &self,
        task_id: Option<String>,
        connector: Option<String>,
    ) -> Result<Vec<OutsideLink>, CoreError> {
        let connector = connector.map(|name| normalize_agent(&name)).transpose()?;
        db::outside_links(&self.connection(), task_id.as_deref(), connector.as_deref())
    }

    /// The task `connector` tied to `outside_id`, if any: how a connector finds the item it made.
    pub fn outside_link(&self, connector: String, outside_id: String) -> Result<Option<OutsideLink>, CoreError> {
        let connector = normalize_agent(&connector)?;
        let link = db::outside_link_by(&self.connection(), &connector, Some(outside_id.trim()), None)?;
        Ok(link.filter(|link| link.outside_id == outside_id.trim()))
    }

    /// Ties a task to an item outside OpenBoard. A task has one link per connector: linking it again
    /// moves the link to the new outside item. Refused when another task already has that item.
    pub fn connect_task(
        &self,
        task_id: String,
        connector: String,
        outside_id: String,
        url: String,
    ) -> Result<OutsideLink, CoreError> {
        let connector = normalize_agent(&connector)?;
        let outside_id = required_text(&outside_id, "Outside id")?;
        let actor = self.current_actor();
        let connection = self.connection();
        db::in_write(&connection, || {
            let task = db::task(&connection, &task_id)?;
            let taken = db::outside_link_by(&connection, &connector, Some(&outside_id), None)?
                .filter(|link| link.outside_id == outside_id && link.task_id != task.id);
            if let Some(taken) = taken {
                let other = db::task(&connection, &taken.task_id)?;
                return Err(CoreError::invalid(format!(
                    "{connector} {outside_id} is linked to {} already.",
                    task_key(&connection, &other)
                )));
            }
            let now = db::now_millis();
            let saved = db::outside_link_by(&connection, &connector, None, Some(&task.id))?
                .filter(|link| link.task_id == task.id);
            let link = match saved.clone() {
                Some(saved) => {
                    OutsideLink { outside_id: outside_id.clone(), url: url.trim().into(), updated_at: now, ..saved }
                }
                None => OutsideLink {
                    id: db::new_id(),
                    task_id: task.id.clone(),
                    connector: connector.clone(),
                    outside_id: outside_id.clone(),
                    url: url.trim().into(),
                    agreed: String::new(),
                    created_at: now,
                    updated_at: now,
                },
            };
            if saved.as_ref() == Some(&link) {
                return Ok(link);
            }
            db::upsert_outside_link(&connection, &link)?;
            let old = saved.map(|saved| format!("{connector} {}", saved.outside_id)).unwrap_or_default();
            if old != format!("{connector} {outside_id}") {
                record(&connection, &task.id, "outside link", &old, &format!("{connector} {outside_id}"), &actor)?;
            }
            Ok(link)
        })
    }

    /// What `connector` keeps on this device: its feed `position` and its own values, each as JSON
    /// text. Empty for a connector that saved nothing.
    pub fn connector_state(&self, connector: String) -> Result<HashMap<String, String>, CoreError> {
        db::connector_state(&self.connection(), &normalize_agent(&connector)?)
    }

    /// Changes what `connector` keeps: `clear` first drops everything, then `unset` keys go and `set`
    /// ones are saved. Values are JSON text (a number, a string in quotes, an object), at most
    /// 64 KB each; `position` is a feed `seq`, 0 or more.
    pub fn set_connector_state(
        &self,
        connector: String,
        set: HashMap<String, String>,
        unset: Vec<String>,
        clear: bool,
    ) -> Result<HashMap<String, String>, CoreError> {
        const MAX_VALUE: usize = 64 * 1024;
        let connector = normalize_agent(&connector)?;
        for (key, value) in &set {
            if key.trim().is_empty() || key.len() > 100 {
                return Err(CoreError::invalid("A state key is 1 to 100 characters."));
            }
            if value.len() > MAX_VALUE {
                return Err(CoreError::invalid(format!("The value of '{key}' is over 64 KB; keep state small.")));
            }
            let parsed: serde_json::Value = serde_json::from_str(value)
                .map_err(|_| CoreError::invalid(format!("The value of '{key}' isn't JSON.")))?;
            if key == "position" && !parsed.as_i64().is_some_and(|seq| seq >= 0) {
                return Err(CoreError::invalid("'position' is a change number (`seq`), 0 or more."));
            }
        }
        let mut connection = self.connection();
        let transaction = db::write(&mut connection)?;
        if clear {
            db::clear_connector_state(&transaction, &connector)?;
        }
        for key in &unset {
            db::set_connector_value(&transaction, &connector, key, None)?;
        }
        for (key, value) in &set {
            db::set_connector_value(&transaction, &connector, key.trim(), Some(value))?;
        }
        let state = db::connector_state(&transaction, &connector)?;
        transaction.commit()?;
        Ok(state)
    }

    /// Brings back a disconnected outside link as it was, with its id, if its task and outside item
    /// are still free for it.
    pub(crate) fn reconnect(&self, link: OutsideLink) -> Result<(), CoreError> {
        let actor = self.current_actor();
        let connection = self.connection();
        db::in_write(&connection, || {
            db::task(&connection, &link.task_id)?;
            crate::apply::check_outside(&connection, &link)?;
            let link = OutsideLink { updated_at: db::now_millis(), ..link.clone() };
            db::upsert_outside_link(&connection, &link)?;
            let shown = format!("{} {}", link.connector, link.outside_id);
            record(&connection, &link.task_id, "outside link", "", &shown, &actor)
        })
    }

    /// Saves what both sides last agreed on for a task's link of `connector`: a JSON object, or empty.
    pub fn set_outside_state(
        &self,
        task_id: String,
        connector: String,
        agreed: String,
    ) -> Result<OutsideLink, CoreError> {
        let connector = normalize_agent(&connector)?;
        let agreed = agreed.trim().to_string();
        if !agreed.is_empty()
            && !serde_json::from_str::<serde_json::Value>(&agreed).is_ok_and(|value| value.is_object())
        {
            return Err(CoreError::invalid("The agreed values are a JSON object, like {\"title\": \"Fix it\"}."));
        }
        let connection = self.connection();
        db::in_write(&connection, || {
            let saved = db::outside_link_by(&connection, &connector, None, Some(&task_id))?
                .filter(|link| link.task_id == task_id)
                .ok_or_else(|| CoreError::invalid(format!("This item has no {connector} link.")))?;
            if saved.agreed == agreed {
                return Ok(saved);
            }
            let link = OutsideLink { agreed, updated_at: db::now_millis(), ..saved };
            db::upsert_outside_link(&connection, &link)?;
            Ok(link)
        })
    }

    /// Unties a task from its item of `connector`. The item over there stays as it is.
    pub fn disconnect_task(&self, task_id: String, connector: String) -> Result<(), CoreError> {
        let connector = normalize_agent(&connector)?;
        let actor = self.current_actor();
        let connection = self.connection();
        db::in_write(&connection, || {
            let link = db::outside_link_by(&connection, &connector, None, Some(&task_id))?
                .filter(|link| link.task_id == task_id)
                .ok_or_else(|| CoreError::invalid(format!("This item has no {connector} link.")))?;
            db::delete_row(&connection, "outside", &link.id)?;
            record(&connection, &task_id, "outside link", &format!("{connector} {}", link.outside_id), "", &actor)
        })
    }

    /// Changes whenever another connection (the `openboard` command, an agent) commits to the store,
    /// so the app knows to reload. Its own writes don't change it.
    pub fn data_version(&self) -> Result<i64, CoreError> {
        Ok(self.connection().query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    pub fn export_json(&self) -> Result<String, CoreError> {
        transfer::export(&self.connection())
    }

    /// One project with its lanes, labels, cycles, modules, and tasks, in the export file format.
    pub fn export_project_json(&self, project_id: String) -> Result<String, CoreError> {
        transfer::export_project(&self.connection(), &project_id)
    }

    pub fn import_json(&self, json: String, mode: ImportMode) -> Result<ImportSummary, CoreError> {
        transfer::import(&mut self.connection(), &json, mode)
    }

    pub fn import_external(&self, project_id: String, content: String) -> Result<i64, CoreError> {
        crate::external_import::import_external(self, &project_id, &content)
    }
}

impl ProjectStore {
    /// The newest change feed number, 0 when there is none.
    pub(crate) fn latest_change(&self) -> Result<i64, CoreError> {
        Ok(self.connection().query_row("SELECT coalesce(max(seq), 0) FROM change_feed", [], |row| row.get(0))?)
    }

    /// Change feed rows after `since`, oldest first, at most `limit`, as change lines.
    #[cfg(test)]
    pub(crate) fn changes_since(&self, since: i64, limit: u32) -> Result<Vec<serde_json::Value>, CoreError> {
        crate::feed::since(&self.connection(), since, limit, "", "")
    }

    /// The same, without what `device` made (for sending to that device) and what `actor` made (a
    /// connector's own writes, so it doesn't get them back).
    pub fn changes_for(
        &self,
        since: i64,
        limit: u32,
        device: &str,
        actor: &str,
    ) -> Result<Vec<serde_json::Value>, CoreError> {
        crate::feed::since(&self.connection(), since, limit, device, actor)
    }

    /// Applies change lines from another device or a connector (see `apply`).
    pub fn apply_changes(&self, lines: &[serde_json::Value]) -> Result<crate::apply::Summary, CoreError> {
        crate::apply::apply(&self.connection(), lines)
    }

    /// Takes back this device's own changes after `after` that were never sent (see `discard`).
    pub(crate) fn discard_changes(&self, after: i64) -> Result<crate::discard::Discarded, CoreError> {
        crate::discard::discard(&self.connection(), after)
    }

    #[cfg(test)]
    pub(crate) fn tests_connection(&self) -> MutexGuard<'_, Connection> {
        self.connection()
    }

    /// This store's device id.
    pub(crate) fn device(&self) -> Result<String, CoreError> {
        db::device_id(&self.connection())
    }

    pub(crate) fn update_task_fields(&self, task: TaskItem, update_commit: bool) -> Result<TaskItem, CoreError> {
        let mut handle = self.connection();
        let transaction = db::write(&mut handle)?;
        let saved = db::task(&transaction, &task.id)?;
        let edited = write_task_edit(&transaction, &saved, task, update_commit, &self.current_actor())?;
        transaction.commit()?;
        Ok(edited)
    }

    pub fn set_actor(&self, actor: impl Into<String>) {
        let actor = actor.into().trim().to_string();
        // The change feed reads it from the connection; a failure here only leaves the feed's actor blank.
        let _ = crate::feed::set_actor(&self.connection(), &actor);
        *self.actor.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = actor;
    }

    pub(crate) fn current_actor(&self) -> String {
        self.actor.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    pub(crate) fn connection(&self) -> MutexGuard<'_, Connection> {
        self.connection.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn task_key(connection: &Connection, task: &TaskItem) -> String {
    db::project(connection, &task.project_id)
        .map(|project| format!("{}-{}", project.key, task.number))
        .unwrap_or_else(|_| task.title.clone())
}

/// Adding `source -> target` creates a cycle iff `source` is already reachable from `target` via `blocks`.
/// The checks `create_item_link` makes, for a link that comes whole (from another device, or brought
/// back from History): both tasks here, the kind's target, no copy of it, and no loop of `blocks`.
pub(crate) fn check_new_link(connection: &Connection, link: &ItemLink) -> Result<(), CoreError> {
    db::task(connection, &link.source_item)?;
    match link.kind {
        LinkKind::Blocks | LinkKind::Relates => {
            let target = link
                .target_item
                .as_deref()
                .filter(|_| link.target_ref.is_none())
                .ok_or_else(|| CoreError::invalid("A link between items needs a target item."))?;
            if target == link.source_item {
                return Err(CoreError::invalid("A work item cannot link to itself."));
            }
            db::task(connection, target)?;
            if db::item_link_exists(connection, &link.source_item, link.kind, Some(target), None)? {
                return Err(CoreError::invalid("That link already exists."));
            }
            if link.kind == LinkKind::Blocks && creates_blocks_cycle(connection, &link.source_item, target)? {
                return Err(CoreError::invalid("That link would create a blocking cycle."));
            }
        }
        LinkKind::Evidence => {
            let reference = link.target_ref.as_deref().filter(|_| link.target_item.is_none()).unwrap_or("");
            required_text(reference, "Evidence reference")?;
            if db::item_link_exists(connection, &link.source_item, link.kind, None, Some(reference))? {
                return Err(CoreError::invalid("That link already exists."));
            }
        }
    }
    Ok(())
}

fn creates_blocks_cycle(connection: &Connection, source: &str, target: &str) -> Result<bool, CoreError> {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    queue.push_back(target.to_string());
    while let Some(current) = queue.pop_front() {
        if current == source {
            return Ok(true);
        }
        if !visited.insert(current.clone()) {
            continue;
        }
        for next in db::blocks_targets(connection, &current)? {
            queue.push_back(next);
        }
    }
    Ok(false)
}

fn record(
    connection: &Connection,
    task_id: &str,
    field: &str,
    old: &str,
    new: &str,
    actor: &str,
) -> Result<(), CoreError> {
    db::record_change(
        connection,
        &TaskChange {
            task_id: task_id.into(),
            at: db::now_millis(),
            field: field.into(),
            old_value: old.into(),
            new_value: new.into(),
            actor: actor.into(),
            outcome: String::new(),
            seq: 0,
        },
        true,
    )
}

/// A history entry that keeps the raw values too (see `db::record_change_raw`).
#[allow(clippy::too_many_arguments)]
fn record_raw(
    connection: &Connection,
    task_id: &str,
    field: &str,
    (old, old_raw): (&str, serde_json::Value),
    (new, new_raw): (&str, serde_json::Value),
    actor: &str,
) -> Result<(), CoreError> {
    let change = TaskChange {
        task_id: task_id.into(),
        at: db::now_millis(),
        field: field.into(),
        old_value: old.into(),
        new_value: new.into(),
        actor: actor.into(),
        outcome: String::new(),
        seq: 0,
    };
    db::record_change_raw(connection, &change, &old_raw, &new_raw)
}

/// One history entry per field that changed.
/// How long after a title or notes change the next one to the same field still counts as the same edit.
const TEXT_EDIT_WINDOW_MS: i64 = 60_000;

/// Typing reaches the store as several saves. A title or notes change that follows the task's latest
/// change, to the same field, within `TEXT_EDIT_WINDOW_MS` extends that entry instead of adding one,
/// so History shows "before → after" once. Typed back to where it began, the entry goes away.
fn record_text(
    connection: &Connection,
    task_id: &str,
    field: &str,
    old: &str,
    new: &str,
    actor: &str,
) -> Result<(), CoreError> {
    let now = db::now_millis();
    if let Some(last) = db::latest_change(connection, task_id)?
        && last.field == field
        && last.actor == actor
        // Never into a change from another device, or its value would be lost.
        && last.outcome.is_empty()
        && now - last.at < TEXT_EDIT_WINDOW_MS
    {
        return if last.old_value == new {
            db::delete_change(connection, last.seq)
        } else {
            db::extend_change(connection, last.seq, new, now)
        };
    }
    record(connection, task_id, field, old, new, actor)
}

/// Checks and saves the editable fields of `task` over `saved`, and records what changed. Without
/// `update_commit` the stored commit link stays as it is.
fn write_task_edit(
    connection: &Connection,
    saved: &TaskItem,
    task: TaskItem,
    update_commit: bool,
    actor: &str,
) -> Result<TaskItem, CoreError> {
    let title = required_text(&task.title, "Task title")?;
    if let Some(due_date) = &task.due_date {
        validate_date(due_date)?;
    }
    let (commit_id, commit_date) = if !update_commit {
        (saved.commit_id.clone(), saved.commit_date.clone())
    } else if task.commit_id == saved.commit_id {
        // A timestamp is derived from Git, never edited independently.
        if task.commit_date != saved.commit_date {
            return Err(CoreError::invalid(
                "Commit timestamps are read-only; change the commit ID to link another commit.",
            ));
        }
        (saved.commit_id.clone(), saved.commit_date.clone())
    } else if let Some(id) = task.commit_id.as_deref().filter(|id| !id.is_empty()) {
        let path: String = connection
            .query_row("SELECT path FROM project_repository WHERE project_id = ?1", [&saved.project_id], |row| {
                row.get(0)
            })
            .map_err(|_| CoreError::invalid("Link a local Git repository in Project Settings first."))?;
        let commit = crate::git::resolve(&path, id)?;
        (Some(commit.id), Some(commit.timestamp))
    } else {
        (None, None)
    };

    if let Some(cycle_id) = &task.cycle_id
        && db::cycle(connection, cycle_id)?.project_id != saved.project_id
    {
        return Err(CoreError::invalid("A task can only join a cycle of its own project."));
    }
    if let Some(module_id) = &task.module_id
        && db::module(connection, module_id)?.project_id != saved.project_id
    {
        return Err(CoreError::invalid("A task can only join a module of its own project."));
    }
    let edited = TaskItem {
        title,
        notes: task.notes,
        kind: task.kind,
        priority: task.priority,
        due_date: task.due_date,
        commit_id,
        commit_date,
        cycle_id: task.cycle_id,
        module_id: task.module_id,
        ..saved.clone()
    };
    db::upsert_task(connection, &edited)?;
    record_edits(connection, saved, &edited, actor)?;
    Ok(edited)
}

fn record_edits(connection: &Connection, saved: &TaskItem, edited: &TaskItem, actor: &str) -> Result<(), CoreError> {
    let id = &edited.id;
    if saved.title != edited.title {
        record_text(connection, id, "title", &saved.title, &edited.title, actor)?;
    }
    if saved.notes != edited.notes {
        record_text(connection, id, "notes", &saved.notes, &edited.notes, actor)?;
    }
    if saved.kind != edited.kind {
        record(connection, id, "type", saved.kind.display(), edited.kind.display(), actor)?;
    }
    if saved.priority != edited.priority {
        record(connection, id, "priority", saved.priority.display(), edited.priority.display(), actor)?;
    }
    if saved.due_date != edited.due_date {
        record(
            connection,
            id,
            "due date",
            saved.due_date.as_deref().unwrap_or(""),
            edited.due_date.as_deref().unwrap_or(""),
            actor,
        )?;
    }
    for (field, old, new) in
        [("commit ID", &saved.commit_id, &edited.commit_id), ("commit date", &saved.commit_date, &edited.commit_date)]
    {
        if old != new {
            record(connection, id, field, old.as_deref().unwrap_or(""), new.as_deref().unwrap_or(""), actor)?;
        }
    }
    if saved.module_id != edited.module_id {
        let name = |id: &Option<String>| {
            id.as_deref().and_then(|id| db::module(connection, id).ok()).map(|m| m.name).unwrap_or_default()
        };
        let (from, to) =
            ((&*name(&saved.module_id), json!(saved.module_id)), (&*name(&edited.module_id), json!(edited.module_id)));
        record_raw(connection, id, "module", from, to, actor)?;
    }
    if saved.cycle_id != edited.cycle_id {
        let name = |id: &Option<String>| {
            id.as_deref().and_then(|id| db::cycle(connection, id).ok()).map(|c| c.name).unwrap_or_default()
        };
        let (from, to) =
            ((&*name(&saved.cycle_id), json!(saved.cycle_id)), (&*name(&edited.cycle_id), json!(edited.cycle_id)));
        record_raw(connection, id, "cycle", from, to, actor)?;
    }
    Ok(())
}

/// How History shows who holds a task: `claude · Working`.
fn agent_value(agent: &str, session: AgentSession) -> String {
    match (agent.is_empty(), session) {
        (true, _) => String::new(),
        (false, AgentSession::None) => agent.to_string(),
        (false, session) => {
            let word = session.as_str();
            format!("{agent} · {}{}", word[..1].to_uppercase(), &word[1..])
        }
    }
}

/// Writes who holds the task and records the change in its history.
fn set_agent(
    connection: &Connection,
    task: &TaskItem,
    agent: &str,
    session: AgentSession,
    claim: &str,
    actor: &str,
) -> Result<(), CoreError> {
    if task.agent == agent && task.agent_session == session && task.agent_claim == claim {
        return Ok(());
    }
    db::set_task_agent(connection, &task.id, agent, session, claim)?;
    if task.agent == agent && task.agent_session == session {
        // A new key alone (a forced take-over by the same name) is no change people see.
        return Ok(());
    }
    record(
        connection,
        &task.id,
        "agent",
        &agent_value(&task.agent, task.agent_session),
        &agent_value(agent, session),
        actor,
    )
}

/// Whether `claim` is the key of the claim on `task`. A claim made before keys existed has none, and
/// any key of the same agent stands for it.
fn holds_key(task: &TaskItem, claim: Option<&str>) -> bool {
    task.agent_claim.is_empty() || claim == Some(task.agent_claim.as_str())
}

/// Refuses a change to a claim from anyone but its holder: another agent, or another session of the
/// same agent. Each check applies only when its value is given.
fn check_holder(
    connection: &Connection,
    task: &TaskItem,
    agent: Option<&str>,
    claim: Option<&str>,
) -> Result<(), CoreError> {
    let name = task_name(connection, task);
    if let Some(agent) = agent
        && agent != task.agent
    {
        return Err(CoreError::invalid(format!("{name} is held by {}, not {agent}.", task.agent)));
    }
    if claim.is_some() && !holds_key(task, claim) {
        return Err(CoreError::invalid(format!(
            "{name} is held by another {} session: pass the claim that claim_task returned.",
            task.agent
        )));
    }
    Ok(())
}

/// A done or archived task has no one working on it: its claim ends, and the agent stays as the one
/// who had it. Every path that finishes or archives a task calls this. Returns whether it ended one.
pub(crate) fn end_claim_if_finished(connection: &Connection, task: &TaskItem, actor: &str) -> Result<bool, CoreError> {
    let finished = task.status == TaskStatus::Done || task.archived_at.is_some();
    if !finished || task.agent_session == AgentSession::None {
        return Ok(false);
    }
    set_agent(connection, task, &task.agent, AgentSession::None, "", actor)?;
    Ok(true)
}

/// The task's id as people see it, like `WEB-12`.
fn task_name(connection: &Connection, task: &TaskItem) -> String {
    match db::project(connection, &task.project_id) {
        Ok(project) if !project.key.is_empty() => format!("{}-{}", project.key, task.number),
        _ => format!("'{}'", task.title),
    }
}

fn set_task_labels_in_tx(
    connection: &Connection,
    task_id: &str,
    label_ids: &[String],
    actor: &str,
) -> Result<TaskItem, CoreError> {
    let task = db::task(connection, task_id)?;
    for label_id in label_ids {
        if db::label(connection, label_id)?.project_id != task.project_id {
            return Err(CoreError::invalid("A task can only use labels from its own project."));
        }
    }
    db::set_task_labels(connection, task_id, label_ids)?;
    let updated = db::task(connection, task_id)?;
    let names = |ids: &[String]| -> Result<String, CoreError> {
        let mut names =
            ids.iter().map(|id| db::label(connection, id).map(|label| label.name)).collect::<Result<Vec<_>, _>>()?;
        names.sort();
        Ok(names.join(", "))
    };
    let (before, after) = (names(&task.label_ids)?, names(&updated.label_ids)?);
    if before != after {
        let ids = |ids: &[String]| {
            let mut ids = ids.to_vec();
            ids.sort();
            serde_json::json!(ids)
        };
        record_raw(
            connection,
            task_id,
            "labels",
            (&before, ids(&task.label_ids)),
            (&after, ids(&updated.label_ids)),
            actor,
        )?;
    }
    Ok(updated)
}

fn move_task(connection: &Connection, id: &str, lane_id: &str, index: u32, actor: &str) -> Result<TaskItem, CoreError> {
    let task = db::task(connection, id)?;
    let lane = db::lane(connection, lane_id)?;
    if lane.project_id != task.project_id {
        return Err(CoreError::invalid("A task can only move to a lane in its own project."));
    }
    let mut order: Vec<String> =
        db::task_ids_in_lane(connection, &lane.id)?.into_iter().filter(|other| other != id).collect();
    order.insert((index as usize).min(order.len()), id.to_string());
    let from = task.lane_id.clone();
    let moved = TaskItem { lane_id: lane.id.clone(), ..task }.with_status(lane.status);
    db::upsert_task(connection, &moved)?;
    db::set_task_order(connection, &order)?;
    if from != lane.id {
        let old = db::lane(connection, &from).map(|lane| lane.name).unwrap_or_default();
        record_raw(connection, id, "status", (&old, json!(from)), (&lane.name, json!(lane.id)), actor)?;
    }
    end_claim_if_finished(connection, &moved, actor)?;
    db::task(connection, id)
}

/// Saves name, notes, key, icon, color, and theme (`ProjectStore::update_project`).
fn updated_project(connection: &Connection, project: Project) -> Result<Project, CoreError> {
    let name = required_text(&project.name, "Project name")?;
    let key = normalized_key(&project.key)?;
    let saved = db::project(connection, &project.id)?;
    if db::key_is_taken(connection, &key, &project.id)? {
        return Err(CoreError::invalid(format!("Another project already uses the key {key}.")));
    }
    let updated = Project {
        name,
        key,
        notes: project.notes,
        // An empty icon is no icon: the app shows a dot, like Arc's spaces without one.
        icon: project.icon.trim().to_string(),
        color: if project.color.trim().is_empty() { saved.color.clone() } else { project.color },
        theme_colors: normalized_theme_colors(&project.theme_colors)?,
        theme_mode: project.theme_mode,
        theme_intensity: project.theme_intensity.clamp(0, 100),
        theme_grain: project.theme_grain.clamp(0, 100),
        ..saved
    };
    db::upsert_project(connection, &updated)?;
    Ok(updated)
}

/// A repository path as typed, checked to be a Git repository; empty is none.
fn repository_path(path: Option<String>) -> Result<Option<String>, CoreError> {
    path.filter(|p| !p.trim().is_empty()).map(|p| crate::git::repository(p.trim())).transpose()
}

/// Links a project to a checked repository path, or unlinks it when there is none.
fn linked_repository(connection: &Connection, project_id: &str, path: Option<String>) -> Result<(), CoreError> {
    if let Some(path) = path {
        connection.execute("INSERT INTO project_repository(project_id, path) VALUES (?1, ?2) ON CONFLICT(project_id) DO UPDATE SET path=excluded.path", [project_id, path.as_str()])?;
    } else {
        connection.execute("DELETE FROM project_repository WHERE project_id = ?1", [project_id])?;
    }
    Ok(())
}

fn new_label(connection: &Connection, project_id: String, name: &str, color: String) -> Result<TaskLabel, CoreError> {
    let name = required_text(name, "Label name")?;
    if !db::project_exists(connection, &project_id)? {
        return Err(CoreError::not_found(&project_id));
    }
    let label = TaskLabel {
        id: db::new_id(),
        sort_order: db::next_label_order(connection, &project_id)?,
        project_id,
        name,
        color,
    };
    db::upsert_label(connection, &label)?;
    Ok(label)
}

fn updated_label(connection: &Connection, label: TaskLabel) -> Result<TaskLabel, CoreError> {
    let name = required_text(&label.name, "Label name")?;
    let updated = TaskLabel { name, color: label.color, ..db::label(connection, &label.id)? };
    db::upsert_label(connection, &updated)?;
    Ok(updated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ThemeMode;
    use serde_json::json;

    fn store() -> Arc<ProjectStore> {
        ProjectStore::open(IN_MEMORY.into()).unwrap()
    }

    fn lane(store: &ProjectStore, project: &Project, status: TaskStatus) -> Lane {
        store.lanes(project.id.clone()).unwrap().into_iter().find(|lane| lane.status == status).unwrap()
    }

    fn titles_in(store: &ProjectStore, lane: &Lane) -> Vec<String> {
        store
            .tasks(lane.project_id.clone())
            .unwrap()
            .into_iter()
            .filter(|task| task.lane_id == lane.id)
            .map(|task| task.title)
            .collect()
    }

    fn lane_names(store: &ProjectStore, project: &Project) -> Vec<String> {
        store.lanes(project.id.clone()).unwrap().into_iter().map(|lane| lane.name).collect()
    }

    #[test]
    fn git_reference_is_immutable_offline_and_survives_export() {
        let store = store();
        let project = store.create_project("Test".into()).unwrap();
        let (path, id) = crate::git::test_repository();
        store.set_project_repository(project.id.clone(), Some(path.clone())).unwrap();
        let mut task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Ship".into(), false).unwrap();
        let claimed = store.claim_task(task.id.clone(), "agent".into(), None, false).unwrap();
        task.commit_id = Some(id[..7].into());
        task = store.update_task(task).unwrap();
        assert_eq!(task.agent_claim, claimed.agent_claim);
        assert_eq!(store.tasks(project.id.clone()).unwrap()[0].agent_claim, claimed.agent_claim);
        store.release_task(task.id.clone(), Some(claimed.agent), Some(claimed.agent_claim)).unwrap();
        assert_eq!(task.commit_id.as_deref(), Some(id.as_str()));
        assert_eq!(task.commit_date.as_deref(), Some("2026-12-06T12:34:56+05:30"));
        let mut legacy: serde_json::Value = serde_json::from_str(&store.export_json().unwrap()).unwrap();
        legacy["version"] = 9.into();
        let old_task = legacy["tasks"][0].as_object_mut().unwrap();
        old_task.remove("commit_id");
        old_task.remove("commit_date");
        store.import_json(legacy.to_string(), ImportMode::Merge).unwrap();
        let merged = store.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!(merged.commit_id, task.commit_id);
        assert_eq!(merged.commit_date, task.commit_date);
        let mut forged = task.clone();
        forged.commit_date = Some("2020-01-01T00:00:00+00:00".into());
        assert!(store.update_task(forged).is_err());
        store.set_project_repository(project.id.clone(), None).unwrap();
        std::fs::remove_dir_all(path).unwrap();
        task.title = "Still editable offline".into();
        task = store.update_task(task).unwrap();
        let done = store.set_task_status(task.id.clone(), TaskStatus::Done).unwrap();
        assert_eq!(done.commit_date, task.commit_date);
        let imported = ProjectStore::open(IN_MEMORY.into()).unwrap();
        imported.import_json(store.export_json().unwrap(), ImportMode::Replace).unwrap();
        assert_eq!(imported.tasks(project.id.clone()).unwrap()[0], done);
        assert!(imported.project_repository(project.id).unwrap().is_none());
        let mut cleared = done;
        cleared.commit_id = None;
        let cleared = store.update_task(cleared).unwrap();
        assert!(cleared.commit_date.is_none());
        let history = store.task_history(task.id).unwrap();
        assert_eq!(history.iter().filter(|change| change.field == "commit ID").count(), 2);
    }

    #[test]
    fn creates_and_lists_projects_in_order() {
        let store = store();
        store.create_project("  Website ".into()).unwrap();
        store.create_project("Book".into()).unwrap();
        let names: Vec<_> = store.projects(false).unwrap().into_iter().map(|p| p.name).collect();
        assert_eq!(names, ["Website", "Book"]);
    }

    #[test]
    fn new_project_gets_default_lanes() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let lanes = store.lanes(project.id).unwrap();
        let shape: Vec<_> = lanes.iter().map(|lane| (lane.name.as_str(), lane.status)).collect();
        assert_eq!(
            shape,
            [
                ("Backlog", TaskStatus::Backlog),
                ("To Do", TaskStatus::Todo),
                ("In Progress", TaskStatus::Doing),
                ("Done", TaskStatus::Done)
            ]
        );
    }

    #[test]
    fn rejects_blank_names_and_titles() {
        let store = store();
        assert!(matches!(store.create_project("  ".into()), Err(CoreError::InvalidInput { .. })));
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        assert!(matches!(store.create_task(todo.id.clone(), "".into(), true), Err(CoreError::InvalidInput { .. })));
        assert!(matches!(store.rename_lane(todo.id, " ".into()), Err(CoreError::InvalidInput { .. })));
        assert!(matches!(store.rename_project(project.id, " ".into()), Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn new_tasks_go_on_top_with_the_lane_status() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let backlog = lane(&store, &project, TaskStatus::Backlog);
        let first = store.create_task(backlog.id.clone(), "First".into(), true).unwrap();
        store.create_task(backlog.id.clone(), "Second".into(), true).unwrap();
        assert_eq!(first.status, TaskStatus::Backlog);
        assert_eq!(first.priority, Priority::NoPriority);
        assert_eq!(titles_in(&store, &backlog), ["Second", "First"]);
    }

    #[test]
    fn create_task_in_unknown_lane_fails() {
        let store = store();
        assert!(matches!(store.create_task("missing".into(), "Task".into(), true), Err(CoreError::NotFound { .. })));
    }

    #[test]
    fn moving_a_task_sets_status_order_and_completion() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let done = lane(&store, &project, TaskStatus::Done);
        let a = store.create_task(todo.id.clone(), "A".into(), true).unwrap();
        store.create_task(done.id.clone(), "Shipped".into(), true).unwrap();

        let moved = store.move_task(a.id.clone(), done.id.clone(), 1).unwrap();
        assert_eq!(moved.status, TaskStatus::Done);
        assert!(moved.completed_at.is_some());
        assert_eq!(titles_in(&store, &done), ["Shipped", "A"]);
        assert_eq!(store.task(a.id.clone()).unwrap().map(|task| task.id), Some(a.id.clone()));
        assert_eq!(store.task("missing".into()).unwrap(), None);

        let back = store.move_task(a.id.clone(), todo.id.clone(), 0).unwrap();
        assert_eq!(back.status, TaskStatus::Todo);
        assert_eq!(back.completed_at, None);
        assert_eq!(titles_in(&store, &todo), ["A"]);

        store.archive_task(a.id.clone()).unwrap();
        assert!(store.task(a.id).unwrap().and_then(|task| task.archived_at).is_some());
    }

    #[test]
    fn move_task_to_swimlane_is_atomic() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let other_project = store.create_project("Other".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let module_a = store.create_module(project.id.clone(), "Core".into(), String::new()).unwrap();
        let module_b = store.create_module(project.id.clone(), "API".into(), String::new()).unwrap();
        let foreign_module = store.create_module(other_project.id.clone(), "Foreign".into(), String::new()).unwrap();
        let label_a = store.create_label(project.id.clone(), "Bug".into(), "red".into()).unwrap();
        let label_b = store.create_label(project.id.clone(), "UI".into(), "blue".into()).unwrap();
        let foreign_label = store.create_label(other_project.id.clone(), "Alien".into(), "gray".into()).unwrap();

        let mut task = store.create_task(todo.id.clone(), "Task".into(), true).unwrap();
        task.module_id = Some(module_a.id.clone());
        task = store.update_task(task).unwrap();
        task = store.set_task_labels(task.id.clone(), vec![label_a.id.clone()]).unwrap();

        // Failing module update rolls back the lane move too.
        let err = store.move_task_to_swimlane(
            task.id.clone(),
            doing.id.clone(),
            0,
            Some(SwimlaneMove::Module { module_id: Some(foreign_module.id) }),
        );
        assert!(err.is_err());
        let unchanged = store.tasks(project.id.clone()).unwrap().into_iter().find(|t| t.id == task.id).unwrap();
        assert_eq!(unchanged.lane_id, todo.id);
        assert_eq!(unchanged.module_id.as_deref(), Some(module_a.id.as_str()));

        // Failing label update rolls back the lane move too.
        let err = store.move_task_to_swimlane(
            task.id.clone(),
            doing.id.clone(),
            0,
            Some(SwimlaneMove::Label { from_label_id: Some(label_a.id.clone()), to_label_id: Some(foreign_label.id) }),
        );
        assert!(err.is_err());
        let unchanged = store.tasks(project.id.clone()).unwrap().into_iter().find(|t| t.id == task.id).unwrap();
        assert_eq!(unchanged.lane_id, todo.id);
        assert_eq!(unchanged.label_ids, vec![label_a.id.clone()]);

        // Valid module move updates lane and module atomically.
        let moved = store
            .move_task_to_swimlane(
                task.id.clone(),
                doing.id.clone(),
                0,
                Some(SwimlaneMove::Module { module_id: Some(module_b.id.clone()) }),
            )
            .unwrap();
        assert_eq!(moved.lane_id, doing.id);
        assert_eq!(moved.module_id.as_deref(), Some(module_b.id.as_str()));

        // Valid priority move updates lane and priority atomically.
        let moved = store
            .move_task_to_swimlane(
                task.id.clone(),
                todo.id.clone(),
                0,
                Some(SwimlaneMove::Priority { priority: Priority::High }),
            )
            .unwrap();
        assert_eq!(moved.lane_id, todo.id);
        assert_eq!(moved.priority, Priority::High);

        // Valid label move updates lane and labels atomically.
        let moved = store
            .move_task_to_swimlane(
                task.id.clone(),
                doing.id.clone(),
                0,
                Some(SwimlaneMove::Label { from_label_id: Some(label_a.id), to_label_id: Some(label_b.id.clone()) }),
            )
            .unwrap();
        assert_eq!(moved.lane_id, doing.id);
        assert_eq!(moved.label_ids, vec![label_b.id]);
    }

    #[test]
    fn reorders_within_a_lane() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        for title in ["C", "B", "A"] {
            store.create_task(todo.id.clone(), title.into(), true).unwrap();
        }
        let a = store.tasks(project.id.clone()).unwrap().into_iter().find(|t| t.title == "A").unwrap();
        store.move_task(a.id.clone(), todo.id.clone(), 2).unwrap();
        assert_eq!(titles_in(&store, &todo), ["B", "C", "A"]);
        store.move_task(a.id, todo.id.clone(), 99).unwrap();
        assert_eq!(titles_in(&store, &todo), ["B", "C", "A"]);
    }

    #[test]
    fn tasks_cannot_move_to_another_projects_lane() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let task = store.create_task(lane(&store, &website, TaskStatus::Todo).id, "A".into(), true).unwrap();
        let result = store.move_task(task.id, lane(&store, &book, TaskStatus::Todo).id, 0);
        assert!(matches!(result, Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn set_task_status_moves_to_the_first_matching_lane() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Backlog).id, "A".into(), true).unwrap();
        let done = store.set_task_status(task.id.clone(), TaskStatus::Done).unwrap();
        assert_eq!(done.lane_id, lane(&store, &project, TaskStatus::Done).id);
        assert!(done.completed_at.is_some());

        let in_progress = lane(&store, &project, TaskStatus::Doing);
        store.delete_lane(in_progress.id, lane(&store, &project, TaskStatus::Todo).id).unwrap();
        let result = store.set_task_status(task.id, TaskStatus::Doing);
        assert!(matches!(result, Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn new_lanes_go_before_done_and_never_become_a_second_backlog() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        store.create_lane(project.id.clone(), "Review".into(), TaskStatus::Doing).unwrap();
        store.create_lane(project.id.clone(), "Released".into(), TaskStatus::Done).unwrap();
        assert_eq!(lane_names(&store, &project), ["Backlog", "To Do", "In Progress", "Review", "Done", "Released"]);
        let result = store.create_lane(project.id.clone(), "Ideas".into(), TaskStatus::Backlog);
        assert!(matches!(result, Err(CoreError::InvalidInput { .. })));
        let backlog = lane(&store, &project, TaskStatus::Backlog);
        assert!(matches!(store.set_lane_status(backlog.id, TaskStatus::Todo), Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn moving_a_lane_keeps_the_backlog_first() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let done = lane(&store, &project, TaskStatus::Done);
        store.move_lane(done.id, 0).unwrap();
        assert_eq!(lane_names(&store, &project), ["Backlog", "Done", "To Do", "In Progress"]);
        let backlog = lane(&store, &project, TaskStatus::Backlog);
        assert!(matches!(store.move_lane(backlog.id, 2), Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn lane_status_change_updates_its_tasks() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let review = store.create_lane(project.id.clone(), "Review".into(), TaskStatus::Doing).unwrap();
        let task = store.create_task(review.id.clone(), "A".into(), true).unwrap();
        assert_eq!(task.status, TaskStatus::Doing);
        store.set_lane_status(review.id, TaskStatus::Done).unwrap();
        let updated = store.tasks(project.id).unwrap().remove(0);
        assert_eq!(updated.status, TaskStatus::Done);
        assert!(updated.completed_at.is_some());
    }

    #[test]
    fn deleting_a_lane_moves_its_tasks() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        store.create_task(todo.id.clone(), "Planned".into(), true).unwrap();
        store.create_task(doing.id.clone(), "Started".into(), true).unwrap();

        store.delete_lane(doing.id.clone(), todo.id.clone()).unwrap();

        assert_eq!(titles_in(&store, &todo), ["Planned", "Started"]);
        assert!(store.tasks(project.id.clone()).unwrap().iter().all(|t| t.status == TaskStatus::Todo));
        assert_eq!(lane_names(&store, &project), ["Backlog", "To Do", "Done"]);
        let backlog = lane(&store, &project, TaskStatus::Backlog);
        assert!(matches!(store.delete_lane(backlog.id.clone(), todo.id.clone()), Err(CoreError::InvalidInput { .. })));
        assert!(matches!(store.delete_lane(todo.id.clone(), todo.id), Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn deleting_a_project_deletes_its_lanes_and_tasks() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Draft".into(), true).unwrap();
        store.delete_project(project.id.clone()).unwrap();
        assert!(store.projects(true).unwrap().is_empty());
        assert!(store.lanes(project.id).unwrap().is_empty());
        assert!(matches!(store.delete_task(task.id), Err(CoreError::NotFound { .. })));
    }

    #[test]
    fn update_task_saves_edits_but_not_lane_or_status() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Draft".into(), true).unwrap();
        let edited = TaskItem {
            title: " Final copy ".into(),
            notes: "Two pages".into(),
            priority: Priority::High,
            due_date: Some("2026-11-20".into()),
            status: TaskStatus::Done,
            lane_id: "elsewhere".into(),
            ..task.clone()
        };
        let saved = store.update_task(edited).unwrap();
        assert_eq!(saved.title, "Final copy");
        assert_eq!(saved.priority, Priority::High);
        assert_eq!((saved.status, saved.lane_id.as_str()), (TaskStatus::Todo, task.lane_id.as_str()));
        let invalid = TaskItem { due_date: Some("2026-02-30".into()), ..task };
        assert!(matches!(store.update_task(invalid), Err(CoreError::InvalidInput { .. })));
    }

    #[test]
    fn archived_projects_are_listed_only_when_asked() {
        let store = store();
        store.create_project("Active".into()).unwrap();
        let archived = store.create_project("Archived".into()).unwrap();
        store.set_project_archived(archived.id, true).unwrap();
        assert_eq!(store.projects(false).unwrap().len(), 1);
        assert_eq!(store.projects(true).unwrap().len(), 2);
    }

    #[test]
    fn data_survives_reopening_the_file() {
        let dir = std::env::temp_dir().join(format!("openboard-test-{}", db::new_id()));
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        let task = {
            let store = ProjectStore::open(path.clone()).unwrap();
            let project = store.create_project("Website".into()).unwrap();
            store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Draft".into(), true).unwrap()
        };
        let reopened = ProjectStore::open(path).unwrap();
        let project = reopened.projects(false).unwrap().remove(0);
        assert_eq!(reopened.tasks(project.id).unwrap(), vec![task]);
        // Windows can't delete a file that's still open.
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn upgrading_a_version_one_store_puts_tasks_in_matching_lanes() {
        let dir = std::env::temp_dir().join(format!("openboard-test-{}", db::new_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        {
            let connection = Connection::open(&path).unwrap();
            db::create_version_one_schema(&connection).unwrap();
            connection
                .execute_batch(
                    "INSERT INTO project VALUES ('p1', 'Old', '', 0, 1, 1);
                     INSERT INTO task VALUES ('t1', 'p1', 'Plan', '', 'todo', 'normal', NULL, 1, 1, NULL);
                     INSERT INTO task VALUES ('t2', 'p1', 'Build', '', 'doing', 'high', '2026-11-20', 2, 1, NULL);
                     INSERT INTO task VALUES ('t3', 'p1', 'Ship', '', 'done', 'low', NULL, 3, 1, 5);",
                )
                .unwrap();
        }
        let store = ProjectStore::open(path).unwrap();
        let project = store.projects(false).unwrap().remove(0);
        assert_eq!(lane_names(&store, &project), ["Backlog", "To Do", "In Progress", "Done"]);
        assert_eq!(titles_in(&store, &lane(&store, &project, TaskStatus::Todo)), ["Plan"]);
        assert_eq!(titles_in(&store, &lane(&store, &project, TaskStatus::Doing)), ["Build"]);
        let shipped = store.tasks(project.id.clone()).unwrap().into_iter().find(|t| t.id == "t3").unwrap();
        assert_eq!((shipped.status, shipped.completed_at), (TaskStatus::Done, Some(5)));

        assert_eq!((project.key.as_str(), project.icon.as_str()), ("OLD", crate::model::DEFAULT_PROJECT_ICON));
        let tasks = store.tasks(project.id.clone()).unwrap();
        let by_id = |id: &str| tasks.iter().find(|t| t.id == id).unwrap().clone();
        assert_eq!([by_id("t1").number, by_id("t2").number, by_id("t3").number], [1, 2, 3]);
        assert_eq!(by_id("t1").priority, Priority::NoPriority);
        assert_eq!(by_id("t2").priority, Priority::High);
        let next = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Next".into(), true).unwrap();
        assert_eq!(next.number, 4);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn projects_get_unique_keys_and_task_numbers_are_never_reused() {
        let store = store();
        let first = store.create_project("Website".into()).unwrap();
        let second = store.create_project("Web".into()).unwrap();
        assert_eq!((first.key.as_str(), second.key.as_str()), ("WEB", "WEB2"));
        assert_ne!(first.color, second.color);

        let todo = lane(&store, &first, TaskStatus::Todo);
        let one = store.create_task(todo.id.clone(), "One".into(), false).unwrap();
        let two = store.create_task(todo.id.clone(), "Two".into(), false).unwrap();
        assert_eq!((one.number, two.number), (1, 2));
        assert_eq!(titles_in(&store, &todo), ["One", "Two"]);
        store.delete_task(two.id).unwrap();
        assert_eq!(store.create_task(todo.id, "Three".into(), true).unwrap().number, 3);
    }

    #[test]
    fn update_project_validates_and_normalizes_the_key() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let updated = store
            .update_project(Project {
                key: " site ".into(),
                icon: "globe".into(),
                color: "teal".into(),
                ..website.clone()
            })
            .unwrap();
        assert_eq!((updated.key.as_str(), updated.icon.as_str(), updated.color.as_str()), ("SITE", "globe", "teal"));
        assert!(store.update_project(Project { key: "boo".into(), ..book.clone() }).is_ok());
        assert!(matches!(
            store.update_project(Project { key: "SITE".into(), ..book }),
            Err(CoreError::InvalidInput { .. })
        ));
        assert!(matches!(
            store.update_project(Project { key: "1X".into(), ..website }),
            Err(CoreError::InvalidInput { .. })
        ));
    }

    #[test]
    fn project_theme_is_saved_and_clamped() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        assert!(project.theme_colors.is_empty());
        assert_eq!((project.theme_mode, project.theme_intensity, project.theme_grain), (ThemeMode::Auto, 50, 0));
        let updated = store
            .update_project(Project {
                theme_colors: vec![" #a1b2c3 ".into(), "#000000".into()],
                theme_mode: ThemeMode::Dark,
                theme_intensity: 140,
                theme_grain: -3,
                ..project.clone()
            })
            .unwrap();
        assert_eq!(updated.theme_colors, ["#A1B2C3", "#000000"]);
        assert_eq!((updated.theme_mode, updated.theme_intensity, updated.theme_grain), (ThemeMode::Dark, 100, 0));
        let listed = store.projects(false).unwrap().remove(0);
        assert_eq!((listed.theme_colors, listed.theme_mode), (updated.theme_colors, ThemeMode::Dark));
    }

    #[test]
    fn theme_colors_must_be_hex_and_at_most_three() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let with = |colors: &[&str]| Project {
            theme_colors: colors.iter().map(|c| c.to_string()).collect(),
            ..project.clone()
        };
        for bad in [&["red"][..], &["#12345"], &["#12345G"], &["#111111", "#222222", "#333333", "#444444"]] {
            assert!(matches!(store.update_project(with(bad)), Err(CoreError::InvalidInput { .. })), "{bad:?}");
        }
        assert!(store.update_project(with(&["#111111", "#222222", "#333333"])).is_ok());
    }

    #[test]
    fn projects_move_among_active_projects() {
        let store = store();
        let a = store.create_project("A".into()).unwrap();
        let b = store.create_project("B".into()).unwrap();
        let c = store.create_project("C".into()).unwrap();
        let archived = store.create_project("Old".into()).unwrap();
        store.set_project_archived(archived.id.clone(), true).unwrap();

        let names = |projects: Vec<Project>| projects.into_iter().map(|p| p.name).collect::<Vec<_>>();
        assert_eq!(names(store.move_project(c.id.clone(), 0).unwrap()), ["C", "A", "B"]);
        assert_eq!(names(store.move_project(c.id.clone(), 9).unwrap()), ["A", "B", "C"]);
        assert_eq!(names(store.move_project(a.id.clone(), 1).unwrap()), ["B", "A", "C"]);
        assert_eq!(names(store.projects(true).unwrap()), ["B", "A", "C", "Old"]);
        assert!(matches!(store.move_project(archived.id, 0), Err(CoreError::InvalidInput { .. })));
        let _ = b;
    }

    #[test]
    fn labels_belong_to_one_project() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let bug = store.create_label(website.id.clone(), "Bug".into(), "red".into()).unwrap();
        let idea = store.create_label(website.id.clone(), "Idea".into(), "yellow".into()).unwrap();
        let other = store.create_label(book.id.clone(), "Chapter".into(), "blue".into()).unwrap();
        let task = store.create_task(lane(&store, &website, TaskStatus::Todo).id, "Fix".into(), true).unwrap();

        let labeled = store.set_task_labels(task.id.clone(), vec![idea.id.clone(), bug.id.clone()]).unwrap();
        let mut expected = vec![bug.id.clone(), idea.id.clone()];
        expected.sort();
        assert_eq!(labeled.label_ids, expected);
        assert!(matches!(store.set_task_labels(task.id.clone(), vec![other.id]), Err(CoreError::InvalidInput { .. })));

        let renamed = store.update_label(TaskLabel { name: "Defect".into(), ..bug.clone() }).unwrap();
        assert_eq!(renamed.name, "Defect");
        store.delete_label(bug.id).unwrap();
        assert_eq!(store.tasks(website.id.clone()).unwrap()[0].label_ids, vec![idea.id]);
        assert_eq!(store.labels(website.id).unwrap().len(), 1);
    }

    #[test]
    fn update_task_keeps_labels() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let label = store.create_label(project.id.clone(), "Bug".into(), "red".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Fix".into(), true).unwrap();
        let labeled = store.set_task_labels(task.id, vec![label.id.clone()]).unwrap();
        let saved = store.update_task(TaskItem { priority: Priority::Urgent, label_ids: vec![], ..labeled }).unwrap();
        assert_eq!((saved.priority, saved.label_ids), (Priority::Urgent, vec![label.id]));
    }

    #[test]
    fn tasks_join_cycles_and_modules_of_their_own_project() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let sprint = store
            .create_cycle(website.id.clone(), "Sprint 1".into(), "2026-11-16".into(), "2026-11-29".into())
            .unwrap();
        let launch = store.create_module(website.id.clone(), " Launch ".into(), "First release".into()).unwrap();
        let other = store.create_module(book.id.clone(), "Draft".into(), String::new()).unwrap();
        let task = store.create_task(lane(&store, &website, TaskStatus::Todo).id, "Copy".into(), true).unwrap();
        assert_eq!(launch.name, "Launch");

        let planned = store
            .update_task(TaskItem {
                kind: TaskKind::Feature,
                cycle_id: Some(sprint.id.clone()),
                module_id: Some(launch.id.clone()),
                ..task.clone()
            })
            .unwrap();
        assert_eq!((planned.kind, planned.cycle_id.clone()), (TaskKind::Feature, Some(sprint.id.clone())));
        let wrong = store.update_task(TaskItem { module_id: Some(other.id), ..planned.clone() });
        assert!(matches!(wrong, Err(CoreError::InvalidInput { .. })));

        store.delete_cycle(sprint.id).unwrap();
        store.delete_module(launch.id).unwrap();
        let kept = store.tasks(website.id).unwrap().remove(0);
        assert_eq!((kept.cycle_id, kept.module_id, kept.kind), (None, None, TaskKind::Feature));
    }

    #[test]
    fn archiving_a_module_keeps_its_tasks_and_pin() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let module = store.create_module(project.id.clone(), "Launch".into(), String::new()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Ship".into(), true).unwrap();
        store.update_task(TaskItem { module_id: Some(module.id.clone()), ..task }).unwrap();
        let pin = store.pin_item(PinKind::Module, module.id.clone()).unwrap();

        assert!(!module.archived);
        assert!(store.set_module_archived(module.id.clone(), true).unwrap().archived);
        let renamed = store.update_module(Module { name: "Release".into(), ..module.clone() }).unwrap();
        assert!(renamed.archived);
        assert!(!store.set_module_archived(module.id.clone(), false).unwrap().archived);
        assert_eq!(store.tasks(project.id.clone()).unwrap()[0].module_id, Some(module.id));
        assert_eq!(store.pins(project.id).unwrap(), vec![pin]);
    }

    #[test]
    fn cycles_need_a_name_and_ordered_dates() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let backwards =
            store.create_cycle(project.id.clone(), "Sprint".into(), "2026-11-20".into(), "2026-11-10".into());
        assert!(matches!(backwards, Err(CoreError::InvalidInput { .. })));
        let cycle =
            store.create_cycle(project.id.clone(), "Sprint".into(), "2026-11-10".into(), "2026-11-10".into()).unwrap();
        let renamed =
            store.update_cycle(Cycle { name: "Week 46".into(), end_date: "2026-11-16".into(), ..cycle }).unwrap();
        assert_eq!((renamed.name.as_str(), renamed.end_date.as_str()), ("Week 46", "2026-11-16"));
        assert_eq!(store.cycles(project.id).unwrap(), vec![renamed]);
    }

    #[test]
    fn search_finds_titles_and_ids_in_active_projects() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let archived = store.create_project("Old".into()).unwrap();
        let todo = lane(&store, &website, TaskStatus::Todo);
        store.create_task(todo.id.clone(), "Write 100% better copy".into(), true).unwrap();
        store.create_task(todo.id.clone(), "Fix the header".into(), true).unwrap();
        store.create_task(lane(&store, &archived, TaskStatus::Todo).id, "Fix old header".into(), true).unwrap();
        store.set_project_archived(archived.id, true).unwrap();

        let titles = |query: &str| -> Vec<String> {
            store.search_tasks(query.into(), 10).unwrap().into_iter().map(|t| t.title).collect()
        };
        assert_eq!(titles("header"), ["Fix the header"]);
        assert_eq!(titles("web-2"), ["Fix the header"]);
        assert_eq!(titles("100%"), ["Write 100% better copy"]);
        assert!(titles("  ").is_empty());
    }

    #[test]
    fn search_index_refreshes_after_local_and_external_edits() {
        let path = std::env::temp_dir().join(format!("openboard-search-{}.sqlite", uuid::Uuid::new_v4()));
        let path = path.to_string_lossy().into_owned();
        let reader = ProjectStore::open(path.clone()).unwrap();
        let project = reader.create_project("Website".into()).unwrap();
        let todo = lane(&reader, &project, TaskStatus::Todo);
        let task = reader.create_task(todo.id, "First title".into(), false).unwrap();
        assert_eq!(reader.search_tasks("first title".into(), 10).unwrap(), vec![task.clone()]);

        let task = reader.update_task(TaskItem { title: "Local edit".into(), ..task }).unwrap();
        assert!(reader.search_tasks("first title".into(), 10).unwrap().is_empty());
        assert_eq!(reader.search_tasks("local edit".into(), 10).unwrap(), vec![task.clone()]);

        let writer = ProjectStore::open(path.clone()).unwrap();
        let task = writer.update_task(TaskItem { title: "External edit".into(), ..task }).unwrap();
        assert!(reader.search_tasks("local edit".into(), 10).unwrap().is_empty());
        assert_eq!(reader.search_tasks("external edit".into(), 10).unwrap(), vec![task]);
        drop(writer);
        drop(reader);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn an_editor_saves_only_what_it_changed() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task =
            store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Contact page".into(), false).unwrap();
        // An agent (or the board) sets the priority while the panel still shows the old one.
        store.update_task(TaskItem { priority: Priority::High, ..task.clone() }).unwrap();
        let draft = TaskItem { title: "Contact page copy".into(), ..task.clone() };
        let saved = store.update_task_from(task.clone(), draft).unwrap();
        assert_eq!((saved.title.as_str(), saved.priority), ("Contact page copy", Priority::High));
        let history = store.task_history(task.id).unwrap();
        assert_eq!(history.iter().filter(|c| c.field == "priority").count(), 1, "the priority isn't put back");
    }

    #[test]
    fn quick_text_edits_make_one_history_entry() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task =
            store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Contact page".into(), false).unwrap();
        let mut edited = task.clone();
        for title in ["Contact page c", "Contact page co", "Contact page copy"] {
            edited = store.update_task(TaskItem { title: title.into(), ..edited }).unwrap();
        }
        edited = store.update_task(TaskItem { priority: Priority::High, ..edited }).unwrap();
        edited = store.update_task(TaskItem { notes: "Short".into(), ..edited }).unwrap();
        store.update_task(TaskItem { notes: "".into(), ..edited }).unwrap();

        let history: Vec<(String, String, String)> =
            store.task_history(task.id).unwrap().into_iter().map(|c| (c.field, c.old_value, c.new_value)).collect();
        let row = |f: &str, o: &str, n: &str| (f.to_string(), o.to_string(), n.to_string());
        // Newest first: the notes typed and erased leave nothing; the title is one change.
        assert_eq!(history[0], row("priority", "No priority", "High"));
        assert_eq!(history[1], row("title", "Contact page", "Contact page copy"));
        assert_eq!(history[2].0, "created");
        assert_eq!(history.len(), 3);
    }

    #[test]
    fn search_matches_every_word_anywhere_and_ranks_ids_and_titles_first() {
        let store = store();
        let website = store.create_project("Website".into()).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let todo = lane(&store, &website, TaskStatus::Todo);
        let about = store.create_task(todo.id.clone(), "Write the About page".into(), false).unwrap();
        let post = store.create_task(todo.id.clone(), "Post about the move".into(), false).unwrap();
        let notes = store.create_task(todo.id.clone(), "Polish".into(), false).unwrap();
        store.update_task(TaskItem { notes: "Mention the about page".into(), ..notes }).unwrap();
        let label = store.create_label(website.id.clone(), "Design".into(), "pink".into()).unwrap();
        store.set_task_labels(post.id.clone(), vec![label.id]).unwrap();
        let chapter =
            store.create_task(lane(&store, &book, TaskStatus::Todo).id, "Пишу главу о Токио".into(), false).unwrap();
        store.create_module(book.id.clone(), "Draft".into(), "First pass".into()).unwrap();

        let titles = |query: &str| -> Vec<String> {
            store.search(query.into(), 10).unwrap().tasks.into_iter().map(|t| t.title).collect()
        };
        // Word order doesn't matter; titles beat notes.
        assert_eq!(titles("page about"), ["Write the About page", "Polish"]);
        // A word may match a label or the project name, but one has to hit the task itself.
        assert_eq!(titles("design move"), ["Post about the move"]);
        // Equal matches: newer first.
        assert_eq!(titles("website about"), ["Post about the move", "Write the About page", "Polish"]);
        assert!(titles("website").is_empty());
        // Case-insensitive beyond ASCII, across projects.
        assert_eq!(titles("токио"), [chapter.title.as_str()]);
        // Exact ids win.
        assert_eq!(titles(&format!("{}-{}", website.key.to_lowercase(), about.number))[0], "Write the About page");

        let results = store.search("book".into(), 10).unwrap();
        assert_eq!(results.projects.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(), ["Book"]);
        assert_eq!(store.search("draft".into(), 10).unwrap().modules.len(), 1);
        assert_eq!(store.search("book draft".into(), 10).unwrap().modules.len(), 1);
        assert!(store.search("website draft".into(), 10).unwrap().modules.is_empty());
    }

    #[test]
    fn new_project_form_creates_everything_at_once() {
        let store = store();
        let first = store.create_project("Website".into()).unwrap();
        assert_eq!(store.suggest_project_key("Web stuff".into()).unwrap(), "WS");
        assert_eq!(store.suggest_project_key("Website".into()).unwrap(), "WEB2");

        let draft = NewProject {
            name: "  Garden  ".into(),
            key: "grd".into(),
            icon: "leaf".into(),
            color: "green".into(),
            theme_colors: vec!["#aabbcc".into(), "#112233".into()],
            theme_mode: ThemeMode::Dark,
            theme_intensity: 140,
            theme_grain: -3,
        };
        let project = store.create_project_from(draft.clone()).unwrap();
        assert_eq!(
            (project.name.as_str(), project.key.as_str(), project.icon.as_str(), project.color.as_str()),
            ("Garden", "GRD", "leaf", "green")
        );
        assert_eq!(project.theme_colors, vec!["#AABBCC".to_string(), "#112233".to_string()]);
        assert_eq!((project.theme_mode, project.theme_intensity, project.theme_grain), (ThemeMode::Dark, 100, 0));
        assert_eq!(store.lanes(project.id.clone()).unwrap().len(), store.lanes(first.id.clone()).unwrap().len());

        // A taken key, a bad key, a bad theme, or no name is refused and creates nothing.
        let count = store.projects(true).unwrap().len();
        assert!(store.create_project_from(NewProject { name: "Other".into(), ..draft.clone() }).is_err());
        assert!(store.create_project_from(NewProject { key: "9X".into(), ..draft.clone() }).is_err());
        assert!(
            store
                .create_project_from(NewProject {
                    key: String::new(),
                    theme_colors: vec!["red".into()],
                    ..draft.clone()
                })
                .is_err()
        );
        assert!(
            store.create_project_from(NewProject { name: " ".into(), key: String::new(), ..draft.clone() }).is_err()
        );
        assert_eq!(store.projects(true).unwrap().len(), count);

        // An emoji is a fine icon and survives a round trip.
        let rocket = store
            .create_project_from(NewProject {
                name: "Rockets".into(),
                icon: "🚀".into(),
                key: String::new(),
                ..draft.clone()
            })
            .unwrap();
        assert_eq!(store.projects(false).unwrap().iter().find(|p| p.id == rocket.id).unwrap().icon, "🚀");

        // An empty key and color fall back to the defaults; an empty icon means no icon.
        let plain = store.create_project_from(NewProject::named("Garden".into())).unwrap();
        assert_eq!((plain.key.as_str(), plain.icon.as_str()), ("GAR", ""));
        assert!(!plain.color.is_empty());
    }

    #[test]
    fn removing_a_project_icon_leaves_none_and_survives_export() {
        let store = store();
        let mut project = store.create_project_from(NewProject::named("Garden".into())).unwrap();
        project.icon = String::new();
        assert_eq!(store.update_project(project.clone()).unwrap().icon, "");
        let exported = store.export_json().unwrap();
        store.import_json(exported, ImportMode::Replace).unwrap();
        assert_eq!(store.projects(false).unwrap().iter().find(|p| p.id == project.id).unwrap().icon, "");
    }

    #[test]
    fn pins_keep_their_order_and_go_with_their_items() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let other = store.create_project("Book".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let task = store.create_task(todo.id.clone(), "Fix the header".into(), false).unwrap();
        let cycle = store
            .create_cycle(project.id.clone(), "Sprint 1".into(), "2026-12-01".into(), "2026-12-14".into())
            .unwrap();
        let module = store.create_module(project.id.clone(), "Launch".into(), String::new()).unwrap();

        let task_pin = store.pin_item(PinKind::Task, task.id.clone()).unwrap();
        assert_eq!(store.pin_item(PinKind::Task, task.id.clone()).unwrap().id, task_pin.id);
        store.pin_item(PinKind::Cycle, cycle.id.clone()).unwrap();
        let module_pin = store.pin_item(PinKind::Module, module.id.clone()).unwrap();
        assert!(store.pin_item(PinKind::Task, "missing".into()).is_err());
        assert_eq!(store.pins(other.id.clone()).unwrap(), vec![]);

        let kinds = |pins: Vec<Pin>| pins.into_iter().map(|pin| pin.kind).collect::<Vec<_>>();
        assert_eq!(kinds(store.pins(project.id.clone()).unwrap()), [PinKind::Task, PinKind::Cycle, PinKind::Module]);
        assert_eq!(
            kinds(store.move_pin(module_pin.id.clone(), 0).unwrap()),
            [PinKind::Module, PinKind::Task, PinKind::Cycle]
        );

        store.unpin_item(PinKind::Cycle, cycle.id.clone()).unwrap();
        store.delete_task(task.id.clone()).unwrap();
        assert_eq!(kinds(store.pins(project.id.clone()).unwrap()), [PinKind::Module]);

        // Pins travel in the export file and land back in place.
        let json = store.export_json().unwrap();
        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(json, ImportMode::Replace).unwrap();
        assert_eq!(copy.pins(project.id.clone()).unwrap(), store.pins(project.id.clone()).unwrap());
        store.delete_module(module.id.clone()).unwrap();
        assert!(store.pins(project.id.clone()).unwrap().is_empty());
    }

    #[test]
    fn task_history_lists_each_change_newest_first() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let label = store.create_label(project.id.clone(), "Bug".into(), "red".into()).unwrap();
        let task = store.create_task(todo.id.clone(), "Fix header".into(), false).unwrap();

        store
            .update_task(TaskItem { title: "Fix the header".into(), priority: Priority::High, ..task.clone() })
            .unwrap();
        store.move_task(task.id.clone(), doing.id.clone(), 0).unwrap();
        store.move_task(task.id.clone(), doing.id.clone(), 0).unwrap();
        store.set_task_labels(task.id.clone(), vec![label.id.clone()]).unwrap();
        let unchanged = store.tasks(project.id.clone()).unwrap().into_iter().find(|t| t.id == task.id).unwrap();
        store.update_task(unchanged).unwrap();

        let history = store.task_history(task.id.clone()).unwrap();
        let rows: Vec<(String, String, String)> =
            history.iter().map(|c| (c.field.clone(), c.old_value.clone(), c.new_value.clone())).collect();
        let row = |f: &str, o: &str, n: &str| (f.to_string(), o.to_string(), n.to_string());
        let mut expected = [
            row("created", "", &todo.name),
            row("title", "Fix header", "Fix the header"),
            row("priority", "No priority", "High"),
            row("status", &todo.name, &doing.name),
            row("labels", "", "Bug"),
        ];
        expected.reverse();
        // Same-millisecond entries keep their order; the newest comes first.
        assert_eq!(rows.len(), expected.len());
        assert_eq!(rows.first(), expected.first());
        assert!(expected.iter().all(|e| rows.contains(e)));

        // History travels in the export file and goes with the task.
        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(store.export_json().unwrap(), ImportMode::Replace).unwrap();
        assert_eq!(copy.task_history(task.id.clone()).unwrap(), history);
        store.delete_task(task.id.clone()).unwrap();
        assert!(store.task_history(task.id.clone()).unwrap().is_empty());
    }

    #[test]
    fn archived_tasks_leave_the_board_and_come_back() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let task = store.create_task(todo.id.clone(), "Old idea".into(), false).unwrap();
        store.create_task(todo.id.clone(), "Keep".into(), false).unwrap();
        store.pin_item(PinKind::Task, task.id.clone()).unwrap();

        let archived = store.archive_task(task.id.clone()).unwrap();
        assert!(archived.archived_at.is_some());
        assert_eq!(store.archive_task(task.id.clone()).unwrap().archived_at, archived.archived_at);
        let titles = |tasks: Vec<TaskItem>| tasks.into_iter().map(|t| t.title).collect::<Vec<_>>();
        assert_eq!(titles(store.tasks(project.id.clone()).unwrap()), ["Keep"]);
        assert_eq!(titles(store.archived_tasks(project.id.clone()).unwrap()), ["Old idea"]);
        assert!(store.search("old idea".into(), 10).unwrap().tasks.is_empty());
        assert!(store.pins(project.id.clone()).unwrap().is_empty());

        // Archived tasks travel in the export file.
        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(store.export_json().unwrap(), ImportMode::Replace).unwrap();
        assert_eq!(titles(copy.archived_tasks(project.id.clone()).unwrap()), ["Old idea"]);

        let restored = store.restore_task(task.id.clone()).unwrap();
        assert_eq!((restored.archived_at, restored.lane_id.clone()), (None, todo.id.clone()));
        assert_eq!(titles(store.tasks(project.id.clone()).unwrap()), ["Old idea", "Keep"]);
        let fields: Vec<String> = store.task_history(task.id.clone()).unwrap().into_iter().map(|c| c.field).collect();
        assert_eq!(&fields[..2], ["restored", "archived"]);
    }

    #[test]
    fn an_agent_claims_a_task_and_others_are_refused() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let task = store.create_task(todo.id.clone(), "Header".into(), false).unwrap();

        let claimed = store.claim_task(task.id.clone(), " Claude ".into(), None, false).unwrap();
        assert_eq!((claimed.agent.as_str(), claimed.agent_session), ("claude", AgentSession::Working));
        assert_eq!((claimed.lane_id.clone(), claimed.status), (doing.id.clone(), TaskStatus::Doing));
        assert!(!claimed.agent_claim.is_empty());
        // The same claim again changes nothing; another agent is refused and changes nothing.
        let key = Some(claimed.agent_claim.clone());
        assert_eq!(store.claim_task(task.id.clone(), "claude".into(), key, false).unwrap(), claimed);
        let error = store.claim_task(task.id.clone(), "codex".into(), None, false).unwrap_err().to_string();
        assert!(error.contains("held by claude (working)"), "{error}");
        assert_eq!(db::task(&store.connection(), &task.id).unwrap(), claimed);

        // Blocked still holds it; force takes it over.
        store.set_agent_session(task.id.clone(), AgentSession::Blocked, None, None).unwrap();
        assert!(store.claim_task(task.id.clone(), "codex".into(), None, false).is_err());
        let forced = store.claim_task(task.id.clone(), "codex".into(), None, true).unwrap();
        assert_eq!((forced.agent.as_str(), forced.agent_session), ("codex", AgentSession::Working));

        let history: Vec<(String, String, String)> = store
            .task_history(task.id.clone())
            .unwrap()
            .into_iter()
            .filter(|change| change.field == "agent")
            .map(|change| (change.field, change.old_value, change.new_value))
            .collect();
        assert_eq!(
            history,
            [
                ("agent".into(), "claude · Blocked".into(), "codex · Working".into()),
                ("agent".into(), "claude · Working".into(), "claude · Blocked".into()),
                ("agent".into(), "".into(), "claude · Working".into()),
            ]
        );
    }

    #[test]
    fn two_sessions_of_one_agent_dont_share_a_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap();
        let first = store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        let key = first.agent_claim.clone();

        // A second session with the same name has no key, or another one: refused like another agent.
        let error = store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap_err().to_string();
        assert!(error.contains("held by another claude session (working)"), "{error}");
        assert!(store.claim_task(task.id.clone(), "claude".into(), Some("other-key".into()), false).is_err());
        let wrong = || Some("other-key".to_string());
        let error = store
            .set_agent_session(task.id.clone(), AgentSession::Blocked, Some("claude".into()), wrong())
            .unwrap_err()
            .to_string();
        assert!(error.contains("another claude session"), "{error}");
        assert!(store.release_task(task.id.clone(), Some("claude".into()), wrong()).is_err());
        assert!(store.claim_task(task.id.clone(), "claude".into(), Some("bad key!".into()), false).is_err());

        // The first session goes on with its key; force gives the other one a new key.
        store
            .set_agent_session(task.id.clone(), AgentSession::Blocked, Some("claude".into()), Some(key.clone()))
            .unwrap();
        let resumed = store.claim_task(task.id.clone(), "claude".into(), Some(key.clone()), false).unwrap();
        assert_eq!((resumed.agent_session, resumed.agent_claim.as_str()), (AgentSession::Working, key.as_str()));
        let taken = store.claim_task(task.id.clone(), "claude".into(), None, true).unwrap();
        assert_ne!(taken.agent_claim, key);
        assert!(store.release_task(task.id.clone(), Some("claude".into()), Some(key)).is_err());
        let released =
            store.release_task(task.id.clone(), Some("claude".into()), Some(taken.agent_claim.clone())).unwrap();
        assert_eq!((released.agent_session, released.agent_claim.as_str()), (AgentSession::Idle, ""));
    }

    #[test]
    fn claims_need_a_valid_name_and_an_open_task() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let task = store.create_task(todo.id.clone(), "Header".into(), false).unwrap();
        for bad in ["", "  ", "two words", "ação", &"x".repeat(33)] {
            assert!(store.claim_task(task.id.clone(), bad.into(), None, false).is_err(), "{bad:?}");
        }
        assert!(store.claim_task("missing".into(), "claude".into(), None, false).is_err());
        assert!(store.set_agent_session(task.id.clone(), AgentSession::Blocked, None, None).is_err());
        assert!(store.set_agent_session(task.id.clone(), AgentSession::Idle, None, None).is_err());

        store.set_task_status(task.id.clone(), TaskStatus::Done).unwrap();
        let error = store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap_err().to_string();
        assert!(error.contains("is done"), "{error}");
        store.set_task_status(task.id.clone(), TaskStatus::Todo).unwrap();
        store.archive_task(task.id.clone()).unwrap();
        let error = store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap_err().to_string();
        assert!(error.contains("is archived"), "{error}");
    }

    #[test]
    fn releasing_done_and_archive_end_a_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let task = store.create_task(todo.id.clone(), "Header".into(), false).unwrap();

        // Releasing an unclaimed task changes nothing.
        assert_eq!(store.release_task(task.id.clone(), None, None).unwrap(), task);
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        assert!(store.release_task(task.id.clone(), Some("codex".into()), None).is_err());
        let released = store.release_task(task.id.clone(), Some("claude".into()), None).unwrap();
        assert_eq!((released.agent.as_str(), released.agent_session), ("claude", AgentSession::Idle));
        assert_eq!(released.lane_id, doing.id);
        assert!(store.set_agent_session(task.id.clone(), AgentSession::Blocked, None, None).is_err());

        // The app releases without naming the agent.
        store.claim_task(task.id.clone(), "codex".into(), None, false).unwrap();
        assert_eq!(store.release_task(task.id.clone(), None, None).unwrap().agent_session, AgentSession::Idle);

        store.claim_task(task.id.clone(), "codex".into(), None, false).unwrap();
        let done = store.set_task_status(task.id.clone(), TaskStatus::Done).unwrap();
        assert_eq!((done.agent.as_str(), done.agent_session), ("codex", AgentSession::None));

        store.set_task_status(task.id.clone(), TaskStatus::Todo).unwrap();
        store.claim_task(task.id.clone(), "codex".into(), None, false).unwrap();
        let archived = store.archive_task(task.id.clone()).unwrap();
        assert_eq!((archived.agent.as_str(), archived.agent_session), ("codex", AgentSession::None));
    }

    #[test]
    fn a_save_from_an_older_copy_keeps_the_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap();
        // The app read the task, then an agent claimed it, then the app saves its copy.
        let stale = store.tasks(project.id.clone()).unwrap().remove(0);
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        let saved = store.update_task(TaskItem { title: "Header bar".into(), ..stale }).unwrap();
        assert_eq!((saved.agent.as_str(), saved.agent_session), ("claude", AgentSession::Working));
        let stored = db::task(&store.connection(), &task.id).unwrap();
        assert_eq!((stored.title.as_str(), stored.agent_session), ("Header bar", AgentSession::Working));
    }

    #[test]
    fn claims_travel_in_the_export_file() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap();
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        let exported = store.export_json().unwrap();

        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(exported.clone(), ImportMode::Replace).unwrap();
        // A claim in a file is stale: it arrives handed back, keeping who had it.
        let imported = copy.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!((imported.agent.as_str(), imported.agent_session), ("claude", AgentSession::Idle));
        // Merging keeps a claim live in the store, even from a file that has none (version 8).
        copy.claim_task(task.id.clone(), "codex".into(), None, false).unwrap();
        let mut old: serde_json::Value = serde_json::from_str(&exported).unwrap();
        old["version"] = 8.into();
        for task in old["tasks"].as_array_mut().unwrap() {
            let task = task.as_object_mut().unwrap();
            task.remove("agent");
            task.remove("agent_session");
        }
        copy.import_json(old.to_string(), ImportMode::Merge).unwrap();
        let merged = copy.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!((merged.agent.as_str(), merged.agent_session), ("codex", AgentSession::Working));
        // A file from before agents leaves who had a task alone, held or not.
        copy.release_task(task.id.clone(), Some("codex".into()), None).unwrap();
        copy.import_json(old.to_string(), ImportMode::Merge).unwrap();
        let merged = copy.tasks(project.id.clone()).unwrap().remove(0);
        assert_eq!((merged.agent.as_str(), merged.agent_session), ("codex", AgentSession::Idle));
    }

    #[test]
    fn a_file_cannot_bring_a_bad_or_finished_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let task = store.create_task(todo.id.clone(), "Header".into(), false).unwrap();
        let done = store.create_task(todo.id.clone(), "Footer".into(), false).unwrap();
        store.set_task_status(done.id.clone(), TaskStatus::Done).unwrap();
        let mut file: serde_json::Value = serde_json::from_str(&store.export_json().unwrap()).unwrap();
        for item in file["tasks"].as_array_mut().unwrap() {
            let bad = item["id"] == task.id.as_str();
            item["agent"] = serde_json::json!(if bad { "Two Words" } else { "Claude" });
            item["agent_session"] = serde_json::json!("working");
        }
        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(file.to_string(), ImportMode::Replace).unwrap();
        let bad = db::task(&copy.connection(), &task.id).unwrap();
        assert_eq!((bad.agent.as_str(), bad.agent_session), ("", AgentSession::None));
        let finished = db::task(&copy.connection(), &done.id).unwrap();
        assert_eq!((finished.agent.as_str(), finished.agent_session), ("claude", AgentSession::None));
    }

    #[test]
    fn every_way_to_finish_a_task_ends_its_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let done = lane(&store, &project, TaskStatus::Done);
        let session = |id: &str| db::task(&store.connection(), id).unwrap().agent_session;

        // Retyping the In Progress lane to Done.
        let first = store.create_task(todo.id.clone(), "First".into(), false).unwrap();
        store.claim_task(first.id.clone(), "claude".into(), None, false).unwrap();
        store.set_lane_status(doing.id.clone(), TaskStatus::Done).unwrap();
        assert_eq!(session(&first.id), AgentSession::None);
        store.set_lane_status(doing.id.clone(), TaskStatus::Doing).unwrap();

        // Deleting a lane into the Done lane.
        let second = store.create_task(todo.id.clone(), "Second".into(), false).unwrap();
        store.claim_task(second.id.clone(), "codex".into(), None, false).unwrap();
        store.set_agent_session(second.id.clone(), AgentSession::Blocked, Some("codex".into()), None).unwrap();
        store.delete_lane(doing.id.clone(), done.id.clone()).unwrap();
        assert_eq!(session(&second.id), AgentSession::None);
        let history = store.task_history(second.id.clone()).unwrap();
        assert_eq!((history[0].field.as_str(), history[0].new_value.as_str()), ("agent", "codex"));

        // A done task can't be marked blocked, and archive leaves nothing held to restore.
        assert!(store.set_agent_session(second.id.clone(), AgentSession::Blocked, None, None).is_err());
    }

    #[test]
    fn only_the_holder_changes_its_claim() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap();
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        store.claim_task(task.id.clone(), "codex".into(), None, true).unwrap();
        // claude's stale actions touch nothing of codex's.
        let error = store
            .set_agent_session(task.id.clone(), AgentSession::Blocked, Some("claude".into()), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("held by codex, not claude"), "{error}");
        assert!(store.release_task(task.id.clone(), Some("claude".into()), None).is_err());
        assert!(store.release_task(task.id.clone(), Some(" ".into()), None).is_err());
        let held = db::task(&store.connection(), &task.id).unwrap();
        assert_eq!((held.agent.as_str(), held.agent_session), ("codex", AgentSession::Working));
    }

    #[test]
    fn a_title_save_keeps_the_lane_a_claim_moved_to() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let doing = lane(&store, &project, TaskStatus::Doing);
        let task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap();
        let stale = store.tasks(project.id.clone()).unwrap().remove(0);
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        let saved = store.update_task(TaskItem { title: "Header bar".into(), ..stale }).unwrap();
        // update_task moves nothing: the lane it read under the lock wins over the stale copy.
        let stored = db::task(&store.connection(), &task.id).unwrap();
        assert_eq!(saved, stored);
        assert_eq!((stored.lane_id, stored.status), (doing.id, TaskStatus::Doing));
    }

    #[test]
    fn only_one_of_many_processes_wins_a_claim() {
        let dir = std::env::temp_dir().join(format!("openboard-test-{}", db::new_id()));
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        let task_id = {
            let store = ProjectStore::open(path.clone()).unwrap();
            let project = store.create_project("Website".into()).unwrap();
            store.create_task(lane(&store, &project, TaskStatus::Todo).id, "Header".into(), false).unwrap().id
        };
        // Each agent is its own process with its own connection, so each thread opens its own store.
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|n| {
                let (path, task_id, barrier) = (path.clone(), task_id.clone(), barrier.clone());
                std::thread::spawn(move || {
                    let store = ProjectStore::open(path).unwrap();
                    barrier.wait();
                    // Half share one name: a name alone doesn't make two sessions one claimant.
                    let agent = if n % 2 == 0 { "claude".to_string() } else { format!("agent-{n}") };
                    store.claim_task(task_id, agent, None, false)
                })
            })
            .collect();
        let results: Vec<_> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        // Each loser waited for the winner and saw its claim, rather than failing on the lock.
        for error in results.iter().filter_map(|result| result.as_ref().err()) {
            assert!(error.to_string().contains("held by"), "{error}");
        }
        let store = ProjectStore::open(path).unwrap();
        let claims = store.task_history(task_id).unwrap().into_iter().filter(|c| c.field == "agent").count();
        assert_eq!(claims, 1);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn project_settings_save_goes_into_the_change_feed_whole_or_not_at_all() {
        let store = store();
        let web = store.create_project("Website".into()).unwrap();
        let web = store.update_project(Project { key: "WEB".into(), ..web }).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        store.update_project(Project { key: "BOOK".into(), ..book }).unwrap();
        let bug = store.create_label(web.id.clone(), "Bug".into(), "red".into()).unwrap();
        let last =
            |store: &ProjectStore| store.changes_since(0, 100_000).unwrap().last().unwrap()["seq"].as_i64().unwrap();
        let before = last(&store);

        // A refused save leaves the feed as it was.
        let renamed = TaskLabel { name: "Defect".into(), ..bug.clone() };
        let clash = Project { key: "BOOK".into(), ..web.clone() };
        assert!(
            store.save_project_settings(clash, vec![renamed.clone()], "Design".into(), "pink".into(), None).is_err()
        );
        assert_eq!(last(&store), before);

        let renamed_project = Project { name: "Site".into(), ..web.clone() };
        store.save_project_settings(renamed_project, vec![renamed], "Design".into(), "pink".into(), None).unwrap();
        let lines = store.changes_since(before, 1000).unwrap();
        let has = |entity: &str, op: &str, field: &str, new: &str| {
            lines.iter().any(|line| {
                line["entity"] == entity
                    && line["op"] == op
                    && (field.is_empty() || line["field"] == field)
                    && (line["new"] == new || line["new"]["name"] == new)
            })
        };
        assert!(has("project", "set", "name", "Site"), "{lines:#?}");
        assert!(has("label", "set", "name", "Defect"), "{lines:#?}");
        assert!(has("label", "create", "", "Design"), "{lines:#?}");
        // The linked repository is this Mac's own and never syncs.
        assert!(!lines.iter().any(|line| line.to_string().contains("repository")));
    }

    #[test]
    fn project_settings_save_whole_or_not_at_all() {
        let store = store();
        let web = store.create_project("Website".into()).unwrap();
        let web = store.update_project(Project { key: "WEB".into(), ..web }).unwrap();
        let book = store.create_project("Book".into()).unwrap();
        let book = store.update_project(Project { key: "BOOK".into(), ..book }).unwrap();
        let bug = store.create_label(web.id.clone(), "Bug".into(), "red".into()).unwrap();
        let label_names = |project: &Project| -> Vec<String> {
            store.labels(project.id.clone()).unwrap().into_iter().map(|label| label.name).collect()
        };

        // A clashing key refuses the whole save: the rename and the new label wait too.
        let renamed = TaskLabel { name: "Defect".into(), ..bug.clone() };
        let clash = Project { key: "BOOK".into(), ..web.clone() };
        let error = store.save_project_settings(clash, vec![renamed.clone()], "Design".into(), "pink".into(), None);
        assert!(error.is_err());
        assert_eq!(label_names(&web), ["Bug"]);

        // An empty name is refused, not skipped.
        let empty = TaskLabel { name: "  ".into(), ..bug.clone() };
        let error =
            store.save_project_settings(web.clone(), vec![empty], String::new(), "blue".into(), None).unwrap_err();
        assert_eq!(error.to_string(), "Label name cannot be empty.");

        // A label of another project can't ride along.
        let other = store.create_label(book.id.clone(), "Draft".into(), "blue".into()).unwrap();
        let foreign = TaskLabel { name: "Mine".into(), ..other };
        assert!(store.save_project_settings(web.clone(), vec![foreign], String::new(), "blue".into(), None).is_err());
        assert_eq!(label_names(&book), ["Draft"]);

        // A folder that isn't a Git repository refuses the whole save too.
        let not_git = std::env::temp_dir().join(format!("openboard-test-{}", db::new_id()));
        std::fs::create_dir_all(&not_git).unwrap();
        let folder = Some(not_git.to_string_lossy().into_owned());
        let error =
            store.save_project_settings(web.clone(), vec![renamed.clone()], String::new(), "blue".into(), folder);
        assert!(error.is_err());
        assert_eq!(label_names(&web), ["Bug"]);
        std::fs::remove_dir_all(not_git).unwrap();

        let saved = store
            .save_project_settings(
                Project { name: "Site".into(), ..web.clone() },
                vec![renamed],
                " Design ".into(),
                "pink".into(),
                None,
            )
            .unwrap();
        assert_eq!(saved.name, "Site");
        assert_eq!(label_names(&web), ["Defect", "Design"]);
    }

    #[test]
    fn a_task_ties_to_one_outside_item_per_connector_and_it_exports() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let a = store.create_task(todo.id.clone(), "A".into(), false).unwrap();
        let b = store.create_task(todo.id.clone(), "B".into(), false).unwrap();
        let link = store.connect_task(a.id.clone(), "GitHub".into(), "o/r#24".into(), "https://x/24".into()).unwrap();
        assert_eq!((link.connector.as_str(), link.outside_id.as_str()), ("github", "o/r#24"));
        let taken = store.connect_task(b.id.clone(), "github".into(), "o/r#24".into(), String::new()).unwrap_err();
        assert!(taken.to_string().contains("linked to"), "{taken}");
        assert!(store.connect_task(a.id.clone(), "bad name!".into(), "1".into(), String::new()).is_err());

        // Connecting again moves the link; the id stays.
        let moved = store.connect_task(a.id.clone(), "github".into(), "o/r#25".into(), String::new()).unwrap();
        assert_eq!(moved.id, link.id);
        assert!(store.outside_link("github".into(), "o/r#24".into()).unwrap().is_none());
        assert_eq!(store.outside_link("github".into(), "o/r#25".into()).unwrap().unwrap().task_id, a.id);
        store.connect_task(b.id.clone(), "linear".into(), "ENG-1".into(), String::new()).unwrap();
        assert_eq!(store.outside_links(None, Some("github".into())).unwrap().len(), 1);
        assert_eq!(store.outside_links(Some(b.id.clone()), None).unwrap().len(), 1);

        assert!(store.set_outside_state(a.id.clone(), "github".into(), "[1]".into()).is_err());
        let agreed = store.set_outside_state(a.id.clone(), "github".into(), r#"{"title":"A"}"#.into()).unwrap();
        assert_eq!(agreed.agreed, r#"{"title":"A"}"#);
        assert!(store.set_outside_state(b.id.clone(), "github".into(), "{}".into()).is_err());

        let fields: Vec<String> = store.task_history(a.id.clone()).unwrap().into_iter().map(|h| h.field).collect();
        assert_eq!(fields.iter().filter(|f| *f == "outside link").count(), 2, "{fields:?}");

        let other = self::store();
        other.import_json(store.export_json().unwrap(), ImportMode::Merge).unwrap();
        assert_eq!(other.outside_links(None, None).unwrap(), store.outside_links(None, None).unwrap());

        store.disconnect_task(a.id.clone(), "github".into()).unwrap();
        assert!(store.disconnect_task(a.id.clone(), "github".into()).is_err());
        assert!(store.outside_links(Some(a.id.clone()), None).unwrap().is_empty());
        // Restoring the disconnect brings the link back as it was, with its id.
        let seq: i64 = store
            .connection()
            .query_row("SELECT seq FROM entity_change WHERE entity = 'outside' AND field = 'deleted'", [], |row| {
                row.get(0)
            })
            .unwrap();
        store.restore_change(format!("e{seq}")).unwrap();
        let back = store.outside_links(Some(a.id.clone()), None).unwrap();
        assert_eq!((back[0].id.as_str(), back[0].agreed.as_str()), (link.id.as_str(), r#"{"title":"A"}"#));
        store.disconnect_task(a.id.clone(), "github".into()).unwrap();
        store.delete_task(b.id.clone()).unwrap();
        assert!(store.outside_links(None, None).unwrap().is_empty());
    }

    #[test]
    fn a_store_from_a_build_before_item_links_took_its_place_still_gets_them() {
        let dir = std::env::temp_dir().join(format!("openboard-migrate-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        // That build ran the sync migrations where `add_item_links` now is, had no links, and
        // stopped where `ensure_item_links` is now.
        let same = |a: db::Migration, b: db::Migration| a as usize == b as usize;
        let stop = db::MIGRATIONS.iter().position(|m| same(*m, db::ensure_item_links)).unwrap();
        let old = rusqlite::Connection::open(&path).unwrap();
        for migrate in db::MIGRATIONS[..stop].iter().filter(|m| !same(**m, db::add_item_links)) {
            migrate(&old).unwrap();
        }
        old.pragma_update(None, "user_version", stop as i64).unwrap();
        let device = db::device_id(&old).unwrap();
        drop(old);

        let store = ProjectStore::open(path).unwrap();
        let version: i64 = store.connection().query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
        assert_eq!(version, db::MIGRATIONS.len() as i64);
        assert!(store.item_links(None).unwrap().is_empty());
        assert_eq!(db::device_id(&store.connection()).unwrap(), device);
        let project = store.create_project("Web".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let a = store.create_task(todo.id.clone(), "A".into(), false).unwrap();
        let b = store.create_task(todo.id, "B".into(), false).unwrap();
        store.create_item_link(a.id, LinkKind::Relates, Some(b.id), None).unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_store_that_reached_the_current_schema_without_agent_columns_still_gets_them() {
        let dir = std::env::temp_dir().join(format!("openboard-agent-migrate-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        {
            let store = ProjectStore::open(path.clone()).unwrap();
            store.create_project("Main".into()).unwrap();
        }
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch("ALTER TABLE task DROP COLUMN agent; ALTER TABLE task DROP COLUMN agent_session;")
                .unwrap();
            conn.pragma_update(None, "user_version", (db::MIGRATIONS.len() - 1) as i64).unwrap();
        }

        let store = ProjectStore::open(path).unwrap();
        let version: i64 = store.connection().query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
        assert_eq!(version, db::MIGRATIONS.len() as i64);
        let columns: Vec<String> = store
            .connection()
            .prepare("SELECT name FROM pragma_table_info('task')")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(columns.iter().any(|name| name == "agent"));
        assert!(columns.iter().any(|name| name == "agent_session"));
        assert!(columns.iter().any(|name| name == "agent_claim"));
        let project = store.projects(false).unwrap().remove(0);
        assert!(store.tasks(project.id).unwrap().is_empty());
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_store_missing_skipped_added_columns_including_actor_gets_repaired() {
        let dir = std::env::temp_dir().join(format!("openboard-ensure-cols-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        {
            let store = ProjectStore::open(path.clone()).unwrap();
            store.create_project("Main".into()).unwrap();
        }
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "ALTER TABLE task_change DROP COLUMN actor;
                 ALTER TABLE task DROP COLUMN commit_id;
                 ALTER TABLE task DROP COLUMN commit_date;
                 ALTER TABLE project DROP COLUMN theme_grain;",
            )
            .unwrap();
            // Start just before the repair, however many migrations come after it.
            let same = |a: db::Migration, b: db::Migration| a as usize == b as usize;
            let before = db::MIGRATIONS.iter().position(|m| same(*m, db::ensure_added_columns)).unwrap();
            conn.pragma_update(None, "user_version", before as i64).unwrap();
        }

        let store = ProjectStore::open(path).unwrap();
        let version: i64 = store.connection().query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
        assert_eq!(version, db::MIGRATIONS.len() as i64);

        let project = store.projects(false).unwrap().remove(0);
        let todo = lane(&store, &project, TaskStatus::Todo);
        let task = store.create_task(todo.id, "Check actor".into(), false).unwrap();
        let history = store.task_history(task.id).unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].actor, "");

        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_store_is_one_device_and_stamps_each_edit_with_a_growing_clock() {
        let dir = std::env::temp_dir().join(format!("openboard-device-{}", uuid::Uuid::new_v4()));
        let path = dir.join("store.sqlite").to_string_lossy().into_owned();
        let store = ProjectStore::open(path.clone()).unwrap();
        let device = db::device_id(&store.connection()).unwrap();
        assert!(crate::clock::is_device_id(&device), "{device}");

        let project = store.create_project("Test".into()).unwrap();
        let mut task = store.create_task(lane(&store, &project, TaskStatus::Todo).id, "One".into(), false).unwrap();
        task.priority = Priority::High;
        task = store.update_task(task).unwrap();
        task.title = "Two".into();
        store.update_task(task.clone()).unwrap();
        let stamps = |store: &ProjectStore| -> Vec<(String, String)> {
            let connection = store.connection();
            let mut statement = connection.prepare("SELECT device, clock FROM task_change ORDER BY seq").unwrap();
            statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().map(Result::unwrap).collect()
        };
        let first = stamps(&store);
        assert!(first.len() >= 3, "{first:?}");
        assert!(first.iter().all(|(stamp, _)| *stamp == device));
        let clocks: Vec<&String> = first.iter().map(|(_, clock)| clock).collect();
        assert!(clocks.windows(2).all(|pair| pair[0] < pair[1]), "{clocks:?}");
        assert!(clocks.iter().all(|clock| crate::clock::Clock::parse(clock).is_some_and(|c| c.device == device)));

        // Folding a title edit into the last entry gives it a newer clock.
        task.title = "Three".into();
        store.update_task(task).unwrap();
        let folded = stamps(&store);
        assert_eq!(folded.len(), first.len());
        assert!(folded.last().unwrap().1 > first.last().unwrap().1);

        // The same file opened again is the same device, and its clock goes on from where it was.
        drop(store);
        let reopened = ProjectStore::open(path).unwrap();
        assert_eq!(db::device_id(&reopened.connection()).unwrap(), device);
        let last = folded.last().unwrap().1.clone();
        assert!(db::next_clock(&reopened.connection()).unwrap() > last);

        // Exports leave the id out; an import keeps the importing store's own id and leaves the
        // file's history unstamped.
        let export = reopened.export_json().unwrap();
        assert!(!export.contains(&device));
        let other = ProjectStore::open(IN_MEMORY.into()).unwrap();
        let other_device = db::device_id(&other.connection()).unwrap();
        assert_ne!(other_device, device);
        other.import_json(export, ImportMode::Replace).unwrap();
        assert_eq!(db::device_id(&other.connection()).unwrap(), other_device);
        assert!(stamps(&other).iter().all(|(device, clock)| device.is_empty() && clock.is_empty()));
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_change_feed_records_every_kind_of_write_with_raw_values() {
        let store = store();
        store.set_actor("cli");
        let device = db::device_id(&store.connection()).unwrap();
        let project = store.create_project("Web".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let doing = lane(&store, &project, TaskStatus::Doing);
        let bug = store.create_label(project.id.clone(), "Bug".into(), "red".into()).unwrap();
        let mut task = store.create_task(todo.id.clone(), "Ship".into(), false).unwrap();
        task.priority = Priority::High;
        let task = store.update_task(task).unwrap();
        store.set_task_labels(task.id.clone(), vec![bug.id.clone()]).unwrap();
        store.move_task(task.id.clone(), doing.id.clone(), 0).unwrap();
        store.claim_task(task.id.clone(), "claude".into(), None, false).unwrap();
        store.archive_task(task.id.clone()).unwrap();
        store.restore_task(task.id.clone()).unwrap();
        store.pin_item(PinKind::Task, task.id.clone()).unwrap();
        store.unpin_item(PinKind::Task, task.id.clone()).unwrap();
        store.delete_task(task.id.clone()).unwrap();

        let lines = store.changes_since(0, 1000).unwrap();
        let find = |entity: &str, op: &str, field: Option<&str>| {
            lines
                .iter()
                .find(|line| {
                    line["entity"] == entity && line["op"] == op && field.is_none_or(|field| line["field"] == field)
                })
                .unwrap_or_else(|| panic!("no {entity} {op} {field:?} in {lines:#?}"))
        };
        assert_eq!(find("project", "create", None)["new"]["name"], "Web");
        assert_eq!(find("lane", "create", None)["project_id"], project.id.as_str());
        assert_eq!(find("label", "create", None)["new"]["name"], "Bug");
        let created = find("task", "create", None);
        assert_eq!(created["new"]["title"], "Ship");
        assert!(created["new"].get("agent").is_none() && created["new"].get("label_ids").is_none());
        assert_eq!(find("task", "set", Some("priority"))["new"], "high");
        assert_eq!(find("task", "set", Some("label_ids"))["new"], json!([bug.id]));
        let moved = find("task", "set", Some("lane_id"));
        assert_eq!((&moved["old"], &moved["new"]), (&json!(todo.id), &json!(doing.id)));
        assert_eq!(find("task", "set", Some("status"))["new"], "doing");
        // The lane it moved into says where it went.
        let into = |line: &&serde_json::Value| line["op"] == "order" && line["entity_id"] == doing.id.as_str();
        assert_eq!(lines.iter().find(into).unwrap()["new"], json!([task.id]));
        find("task", "archive", None);
        find("task", "restore", None);
        find("pin", "create", None);
        find("pin", "delete", None);
        assert_eq!(find("task", "delete", None)["entity_id"], task.id.as_str());
        // The deleted task's own History went with it; a copy of the row stays to bring it back.
        let (name, row): (String, String) = store
            .connection()
            .query_row(
                "SELECT old_value, old_raw FROM entity_change WHERE entity = 'task' AND field = 'deleted'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(name, "Ship");
        assert_eq!(serde_json::from_str::<serde_json::Value>(&row).unwrap()["id"], task.id.as_str());

        // Claims stay on this device; every line is this device's, in clock order.
        assert!(!lines.iter().any(|line| line.to_string().contains("claude")), "{lines:#?}");
        assert!(lines.iter().all(|line| line["device"] == device.as_str() && line["actor"] == "cli"));
        assert!(lines.iter().all(|line| line["id"] == format!("{device}:{}", line["seq"]).as_str()));
        let clocks: Vec<&str> = lines.iter().map(|line| line["clock"].as_str().unwrap()).collect();
        assert!(clocks.windows(2).all(|pair| pair[0] < pair[1]));
        let seqs: Vec<i64> = lines.iter().map(|line| line["seq"].as_i64().unwrap()).collect();
        assert_eq!(store.changes_since(seqs[2], 1000).unwrap().len(), lines.len() - 3);
        assert_eq!(store.changes_since(0, 2).unwrap().len(), 2);
    }

    #[test]
    fn the_change_feed_records_order_renames_and_deletes() {
        let store = store();
        let first = store.create_project("First".into()).unwrap();
        let second = store.create_project("Second".into()).unwrap();
        let start = store.changes_since(0, 1000).unwrap().len() as i64;
        let seq_at =
            |store: &ProjectStore| store.changes_since(0, 10_000).unwrap().last().unwrap()["seq"].as_i64().unwrap();
        let since = seq_at(&store);
        assert!(since >= start);

        store.move_project(second.id.clone(), 0).unwrap();
        store.rename_project(first.id.clone(), "Renamed".into()).unwrap();
        store.set_project_archived(first.id.clone(), true).unwrap();
        let lanes = store.lanes(second.id.clone()).unwrap();
        store.move_lane(lanes.last().unwrap().id.clone(), 1).unwrap();
        store.rename_lane(lanes[1].id.clone(), "Next".into()).unwrap();
        let lines = store.changes_since(since, 1000).unwrap();
        let ops: Vec<(String, String, String)> = lines
            .iter()
            .map(|line| {
                let text = |key: &str| line[key].as_str().unwrap_or_default().to_string();
                (text("entity"), text("op"), text("field"))
            })
            .collect();
        let has = |entity: &str, op: &str, field: &str| ops.contains(&(entity.into(), op.into(), field.into()));
        assert!(has("project", "order", "projects"), "{ops:?}");
        assert!(has("project", "set", "name"), "{ops:?}");
        assert!(has("project", "archive", ""), "{ops:?}");
        assert!(has("project", "order", "lanes"), "{ops:?}");
        assert!(has("lane", "set", "name"), "{ops:?}");
        // Moving a project records one order line, not a line per project.
        assert_eq!(ops.iter().filter(|(_, op, _)| op == "order").count(), 2, "{ops:?}");
        let order = lines.iter().find(|line| line["field"] == "projects").unwrap();
        assert_eq!(order["new"][0], second.id.as_str());

        // A replace import records a delete for what the file doesn't have.
        let mut file: serde_json::Value = serde_json::from_str(&store.export_json().unwrap()).unwrap();
        let keep = |items: &mut serde_json::Value, key: &str| {
            items.as_array_mut().unwrap().retain(|item| item[key] == second.id.as_str());
        };
        keep(&mut file["projects"], "id");
        for kind in ["lanes", "labels", "cycles", "modules", "tasks", "pins"] {
            keep(&mut file[kind], "project_id");
        }
        let before = seq_at(&store);
        store.import_json(file.to_string(), ImportMode::Replace).unwrap();
        let deletes: Vec<serde_json::Value> =
            store.changes_since(before, 1000).unwrap().into_iter().filter(|line| line["op"] == "delete").collect();
        assert_eq!(deletes.len(), 1, "{deletes:#?}");
        assert_eq!(
            (deletes[0]["entity"].as_str(), deletes[0]["entity_id"].as_str()),
            (Some("project"), Some(first.id.as_str()))
        );
    }

    #[test]
    fn item_links_enforce_rules_track_blocked_state_and_export() {
        let store = store();
        let project = store.create_project("Website".into()).unwrap();
        let todo = lane(&store, &project, TaskStatus::Todo);
        let done = lane(&store, &project, TaskStatus::Done);
        let a = store.create_task(todo.id.clone(), "A".into(), false).unwrap();
        let b = store.create_task(todo.id.clone(), "B".into(), false).unwrap();
        let c = store.create_task(todo.id.clone(), "C".into(), false).unwrap();

        // Self-links are refused.
        assert!(matches!(
            store.create_item_link(a.id.clone(), LinkKind::Blocks, Some(a.id.clone()), None),
            Err(CoreError::InvalidInput { .. })
        ));

        // A blocks B, B blocks C.
        let ab = store.create_item_link(a.id.clone(), LinkKind::Blocks, Some(b.id.clone()), None).unwrap();
        let _bc = store.create_item_link(b.id.clone(), LinkKind::Blocks, Some(c.id.clone()), None).unwrap();
        let rel = store.create_item_link(a.id.clone(), LinkKind::Relates, Some(c.id.clone()), None).unwrap();
        let ev = store
            .create_item_link(a.id.clone(), LinkKind::Evidence, None, Some("https://example.com/pr/1".into()))
            .unwrap();

        // Duplicate links and reverse relates are refused.
        assert!(matches!(
            store.create_item_link(a.id.clone(), LinkKind::Blocks, Some(b.id.clone()), None),
            Err(CoreError::InvalidInput { .. })
        ));
        assert!(matches!(
            store.create_item_link(c.id.clone(), LinkKind::Relates, Some(a.id.clone()), None),
            Err(CoreError::InvalidInput { .. })
        ));
        // Blocks cycle (C -> A) is refused.
        assert!(matches!(
            store.create_item_link(c.id.clone(), LinkKind::Blocks, Some(a.id.clone()), None),
            Err(CoreError::InvalidInput { .. })
        ));

        // B and C are blocked while A and B are open.
        let mut blocked = store.blocked_task_ids(Some(project.id.clone())).unwrap();
        blocked.sort();
        let mut expected = vec![b.id.clone(), c.id.clone()];
        expected.sort();
        assert_eq!(blocked, expected);

        // Moving A to Done unblocks B, while C stays blocked by B.
        store.move_task(a.id.clone(), done.id.clone(), 0).unwrap();
        assert_eq!(store.blocked_task_ids(Some(project.id.clone())).unwrap(), vec![c.id.clone()]);

        // Archiving keeps links; export/import preserves them.
        store.archive_task(b.id.clone()).unwrap();
        assert!(store.item_links(Some(b.id.clone())).unwrap().iter().any(|l| l.id == ab.id));
        let copy = ProjectStore::open(IN_MEMORY.into()).unwrap();
        copy.import_json(store.export_json().unwrap(), ImportMode::Replace).unwrap();
        assert_eq!(copy.item_links(None).unwrap().len(), 4);

        // Deleting a link records history and removes it.
        store.delete_item_link(rel.id.clone()).unwrap();
        store.delete_item_link(ev.id.clone()).unwrap();
        assert_eq!(store.item_links(Some(a.id.clone())).unwrap().len(), 1);
        let history_fields: Vec<String> =
            store.task_history(a.id.clone()).unwrap().into_iter().map(|h| h.field).collect();
        assert!(history_fields.iter().any(|f| f == "links"));
    }
}
