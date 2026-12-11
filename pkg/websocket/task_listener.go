// Vikunja is a to-do list application to facilitate your life.
// Copyright 2018-present Vikunja and contributors. All rights reserved.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package websocket

import (
	"encoding/json"

	"code.vikunja.io/api/pkg/db"
	"code.vikunja.io/api/pkg/events"
	"code.vikunja.io/api/pkg/log"
	"code.vikunja.io/api/pkg/models"

	"github.com/ThreeDotsLabs/watermill/message"
)

// EventProjectTasksChanged is pushed to every user who can read a project
// whenever a task in it is created, updated (incl. bucket moves, labels,
// assignees) or deleted. It only carries ids: clients refetch what they show,
// so no task content is sent over the socket and permissions stay with the API.
const EventProjectTasksChanged = "project.tasks.changed"

// ProjectTasksChanged is the payload of EventProjectTasksChanged.
type ProjectTasksChanged struct {
	ProjectID int64 `json:"project_id"`
	TaskID    int64 `json:"task_id"`
	DoerID    int64 `json:"doer_id"`
}

type taskRef struct {
	ID        int64 `json:"id"`
	ProjectID int64 `json:"project_id"`
}

type userRef struct {
	ID int64 `json:"id"`
}

// TaskChangedListener turns task events into EventProjectTasksChanged pushes.
type TaskChangedListener struct {
	source string
}

func (l *TaskChangedListener) Name() string { return "websocket.push.project.tasks." + l.source }

func (l *TaskChangedListener) Handle(msg *message.Message) error {
	hub := GetHub()
	if hub == nil {
		return nil
	}

	var changes []ProjectTasksChanged

	if l.source == (&models.TasksBatchCreatedEvent{}).Name() {
		var event struct {
			Tasks []*taskRef `json:"tasks"`
			Doer  *userRef   `json:"doer"`
		}
		if err := json.Unmarshal(msg.Payload, &event); err != nil {
			return err
		}
		for _, t := range event.Tasks {
			if t != nil {
				changes = append(changes, ProjectTasksChanged{ProjectID: t.ProjectID, TaskID: t.ID, DoerID: doerID(event.Doer)})
			}
		}
	} else {
		// task.created / task.updated / task.deleted all share {task, doer}.
		var event struct {
			Task *taskRef `json:"task"`
			Doer *userRef `json:"doer"`
		}
		if err := json.Unmarshal(msg.Payload, &event); err != nil {
			return err
		}
		if event.Task != nil {
			changes = append(changes, ProjectTasksChanged{ProjectID: event.Task.ProjectID, TaskID: event.Task.ID, DoerID: doerID(event.Doer)})
		}
	}

	if len(changes) == 0 {
		return nil
	}

	s := db.NewSession()
	defer s.Close()

	recipients := map[int64][]int64{} // projectID -> user ids (looked up once per project)
	for _, c := range changes {
		if c.ProjectID <= 0 {
			continue
		}
		uids, ok := recipients[c.ProjectID]
		if !ok {
			var err error
			uids, err = models.GetUserIDsWithProjectAccess(s, c.ProjectID)
			if err != nil {
				// A deleted project has nobody left to notify.
				log.Debugf("WebSocket: no recipients for project %d: %v", c.ProjectID, err)
				uids = nil
			}
			recipients[c.ProjectID] = uids
		}
		for _, uid := range uids {
			hub.PublishForUser(uid, EventProjectTasksChanged, c)
		}
	}
	return nil
}

func doerID(u *userRef) int64 {
	if u == nil {
		return 0
	}
	return u.ID
}

func registerTaskListeners() {
	for _, name := range []string{
		(&models.TaskCreatedEvent{}).Name(),
		(&models.TasksBatchCreatedEvent{}).Name(),
		(&models.TaskUpdatedEvent{}).Name(),
		(&models.TaskDeletedEvent{}).Name(),
	} {
		events.RegisterListener(name, &TaskChangedListener{source: name})
	}
}
