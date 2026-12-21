// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"sync"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// FolderConnectConcurrency is the maximum number of connections a folder
// batch-connect job opens at the same time.
const FolderConnectConcurrency = 3

// FolderConnectProgress describes one folder batch-connect job.
type FolderConnectProgress struct {
	Folder    string
	Total     int
	Completed int
	Failed    int
	Running   bool
	Canceled  bool
}

type folderConnectJob struct {
	folder    string
	targets   []string
	cancel    chan struct{}
	cancelOne sync.Once
	done      chan struct{}

	mu        sync.Mutex
	completed int
	failed    int
	running   bool
	canceled  bool
	active    map[string]func(bool)
}

// folderConnectMu guards folderConnectJobs. The mutex is intentionally small:
// only progress bookkeeping lives behind it, while all signal reads/writes
// happen on the UI thread.
type folderConnectRegistry struct {
	mu   sync.Mutex
	jobs map[string]*folderConnectJob
}

func (r *folderConnectRegistry) ensure() {
	if r.jobs == nil {
		r.jobs = map[string]*folderConnectJob{}
	}
}

// ConnectFolder connects every disconnected connection under folder (including
// nested subfolders) through a controlled queue of at most
// FolderConnectConcurrency parallel connections. The job can be cancelled with
// CancelFolderConnect.
func (s *AppState) ConnectFolder(c *ui.Context, folder string) {
	folder = normalizeFolderPathLenient(folder)
	if folder == "" || c == nil {
		return
	}
	var targets []kafka.ClusterProfile
	for _, p := range s.FolderProfiles(folder) {
		switch s.ConnStateOf(p.ID).Status {
		case StatusConnected, StatusConnecting:
			continue
		}
		targets = append(targets, p)
	}
	if len(targets) == 0 {
		return
	}
	// A repeated click restarts the job instead of stacking duplicate queues.
	s.CancelFolderConnect(folder)

	job := &folderConnectJob{
		folder:  folder,
		cancel:  make(chan struct{}),
		done:    make(chan struct{}),
		running: true,
		active:  map[string]func(bool){},
	}
	for _, p := range targets {
		job.targets = append(job.targets, p.ID)
	}

	s.folderConnect.mu.Lock()
	s.folderConnect.ensure()
	s.folderConnect.jobs[folder] = job
	s.folderConnect.mu.Unlock()

	s.publishFolderConnect(job)
	s.Debugf("folder", tr("开始批量连接文件夹 %s：%d 个连接（并发 %d）"), folder, len(targets), FolderConnectConcurrency)
	go s.runFolderConnect(c, job, targets)
}

// publishFolderConnect mirrors a job's progress into the FolderStates signal.
// It must be called on the UI thread (ConnectFolder/callbacks/c.Post).
func (s *AppState) publishFolderConnect(job *folderConnectJob) {
	if s.FolderStates == nil || job == nil {
		return
	}
	job.mu.Lock()
	progress := FolderConnectProgress{
		Folder:    job.folder,
		Total:     len(job.targets),
		Completed: job.completed,
		Failed:    job.failed,
		Running:   job.running,
		Canceled:  job.canceled,
	}
	job.mu.Unlock()
	cur := maps.Clone(s.FolderStates.Peek())
	if cur == nil {
		cur = map[string]FolderConnectProgress{}
	}
	cur[job.folder] = progress
	s.FolderStates.Set(cur)
}

func (s *AppState) finishFolderConnectPublish(job *folderConnectJob) {
	if s.FolderStates == nil || job == nil {
		return
	}
	cur := maps.Clone(s.FolderStates.Peek())
	if cur == nil {
		return
	}
	delete(cur, job.folder)
	s.FolderStates.Set(cur)
}

// runFolderConnect is the coordinator goroutine: it feeds at most
// FolderConnectConcurrency profile connections at once and waits for each to
// finish before starting the next. All signal writes happen in connectProfile
// callbacks on the UI thread via c.Post.
func (s *AppState) runFolderConnect(c *ui.Context, job *folderConnectJob, targets []kafka.ClusterProfile) {
	defer close(job.done)
	sem := make(chan struct{}, FolderConnectConcurrency)
	var wg sync.WaitGroup
	canceled := false
	for _, target := range targets {
		select {
		case <-job.cancel:
			canceled = true
		default:
		}
		if canceled {
			break
		}
		select {
		case <-job.cancel:
			canceled = true
		case sem <- struct{}{}:
		}
		if canceled {
			break
		}
		p := target
		wg.Add(1)
		taskDone := make(chan struct{})
		var once sync.Once
		release := func(success bool) {
			once.Do(func() {
				job.mu.Lock()
				delete(job.active, p.ID)
				if success {
					job.completed++
				} else {
					job.failed++
				}
				job.mu.Unlock()
				s.publishFolderConnect(job)
				<-sem
				close(taskDone)
				wg.Done()
			})
		}
		job.mu.Lock()
		job.active[p.ID] = release
		job.mu.Unlock()
		c.Post(func() {
			select {
			case <-job.cancel:
				release(false)
				return
			default:
			}
			live, ok := s.Profile(p.ID)
			if !ok {
				release(false)
				return
			}
			s.connectProfileWithDone(c, live.ID, live, false, func() {
				release(s.ConnStateOf(live.ID).Status == StatusConnected)
			})
		})
		select {
		case <-job.cancel:
			canceled = true
		case <-taskDone:
		}
		if canceled {
			break
		}
	}
	if canceled {
		// Cancel the active sessions so their in-flight network tasks stop and
		// the queued entries are skipped.
		job.mu.Lock()
		activeIDs := make([]string, 0, len(job.active))
		releases := make([]func(bool), 0, len(job.active))
		for id, rel := range job.active {
			activeIDs = append(activeIDs, id)
			releases = append(releases, rel)
		}
		job.mu.Unlock()
		c.Post(func() {
			for _, id := range activeIDs {
				if s.ConnStateOf(id).Status == StatusConnecting {
					s.resetProfileContext(id)
					s.resetInFlightFor(id)
					s.setConnState(id, ConnState{Status: StatusIdle, Message: tr("已取消连接")})
				}
			}
			// Cancelling the profile context discards the in-flight result
			// before its callback can run, so release the slots explicitly on
			// the UI thread to unblock the coordinator instead of waiting
			// forever. Release runs here so progress signal writes stay on
			// the UI thread.
			for _, rel := range releases {
				rel(false)
			}
		})
	}
	wg.Wait()
	job.mu.Lock()
	job.running = false
	job.mu.Unlock()
	s.folderConnect.mu.Lock()
	if s.folderConnect.jobs[job.folder] == job {
		delete(s.folderConnect.jobs, job.folder)
	}
	s.folderConnect.mu.Unlock()
	job.mu.Lock()
	completed, failed, wasCanceled := job.completed, job.failed, job.canceled
	job.mu.Unlock()
	if c != nil {
		title := tr("文件夹批量连接完成：") + job.folder
		if wasCanceled {
			title = tr("已取消文件夹批量连接：") + job.folder
		}
		desc := tr("成功 ") + strconv.Itoa(completed) + tr(" 个，失败 ") + strconv.Itoa(failed) + tr(" 个")
		c.Post(func() {
			if wasCanceled {
				s.Debugf("folder", tr("已取消批量连接文件夹 %s（完成 %d，失败 %d）"), job.folder, completed, failed)
			} else {
				s.Debugf("folder", tr("批量连接文件夹 %s 完成：成功 %d，失败 %d"), job.folder, completed, failed)
			}
			s.finishFolderConnectPublish(job)
			c.AddToast(ui.Toast{Title: title, Description: desc})
		})
	}
}

// cancelFolderJobsForProfile cancels every running folder batch-connect job
// that still targets the profile (queued or in-flight), so disconnecting the
// profile cannot be undone by a pending batch attempt.
func (s *AppState) cancelFolderJobsForProfile(id string) {
	s.folderConnect.mu.Lock()
	var folders []string
	for folder, job := range s.folderConnect.jobs {
		job.mu.Lock()
		running := job.running
		targeted := false
		for _, tid := range job.targets {
			if tid == id {
				targeted = true
				break
			}
		}
		job.mu.Unlock()
		if running && targeted {
			folders = append(folders, folder)
		}
	}
	s.folderConnect.mu.Unlock()
	for _, folder := range folders {
		s.CancelFolderConnect(folder)
	}
}

// DisconnectFolder disconnects every online or connecting connection under
// folder (including nested subfolders) in one action. Running batch-connect
// jobs of the folder are cancelled first; all runtime session data is
// discarded without persisting it, while saved connection profiles and
// credentials remain. It returns how many connections were disconnected.
func (s *AppState) DisconnectFolder(c *ui.Context, folder string) int {
	folder = normalizeFolderPathLenient(folder)
	if folder == "" {
		return 0
	}
	s.CancelFolderConnect(folder)
	count := 0
	for _, p := range s.FolderProfiles(folder) {
		if s.disconnectProfile(c, p.ID, false) {
			count++
		}
	}
	if count > 0 {
		s.Debugf("folder", tr("一键断开文件夹 %s：%d 个连接"), folder, count)
		if c != nil {
			c.AddToast(ui.Toast{
				Title:       tr("已断开文件夹 ") + folder,
				Description: fmt.Sprintf(tr("已断开 %d 个连接，连接配置仍保留，内存与缓存数据已丢弃"), count),
			})
		}
	}
	return count
}

// CancelFolderConnect cancels a running folder batch-connect job. Queued
// connections are skipped and connecting ones are stopped. It reports whether
// a job was active.
func (s *AppState) CancelFolderConnect(folder string) bool {
	folder = normalizeFolderPathLenient(folder)
	s.folderConnect.mu.Lock()
	job := s.folderConnect.jobs[folder]
	s.folderConnect.mu.Unlock()
	if job == nil {
		return false
	}
	job.mu.Lock()
	job.canceled = true
	job.mu.Unlock()
	job.cancelOne.Do(func() { close(job.cancel) })
	s.publishFolderConnect(job)
	return true
}

// FolderConnectProgress returns the progress of the latest batch-connect job
// of folder. When no job is active the last counters are returned for the
// matching active job; a finished job reports Running=false.
func (s *AppState) FolderConnectProgress(folder string) FolderConnectProgress {
	folder = normalizeFolderPathLenient(folder)
	s.folderConnect.mu.Lock()
	job := s.folderConnect.jobs[folder]
	s.folderConnect.mu.Unlock()
	if job == nil {
		return FolderConnectProgress{Folder: folder}
	}
	job.mu.Lock()
	defer job.mu.Unlock()
	return FolderConnectProgress{
		Folder:    folder,
		Total:     len(job.targets),
		Completed: job.completed,
		Failed:    job.failed,
		Running:   job.running,
		Canceled:  job.canceled,
	}
}

// waitFolderConnect blocks until the folder's current job finishes. It is
// primarily useful in tests; deadline is supplied by the caller's context.
func (s *AppState) waitFolderConnect(ctx context.Context, folder string) bool {
	folder = normalizeFolderPathLenient(folder)
	s.folderConnect.mu.Lock()
	job := s.folderConnect.jobs[folder]
	s.folderConnect.mu.Unlock()
	if job == nil {
		return true
	}
	select {
	case <-job.done:
		return true
	case <-ctx.Done():
		return false
	}
}
