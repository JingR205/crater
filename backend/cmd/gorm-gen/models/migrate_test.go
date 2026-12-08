// Copyright 2026 The Crater Project Team, RAIDS-Lab
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"strings"
	"testing"
	"time"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/raids-lab/crater/dao/model"
)

func TestSnapshotOperationMigrationAndRollback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:snapshot_operation_migration?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}

	migration := snapshotOperationMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}

	if !db.Migrator().HasTable(&model.SnapshotOperation{}) {
		t.Fatal("snapshot operations table is missing")
	}

	key := strings.Repeat("a", 64)
	first := model.SnapshotOperation{
		UserID: 1, ImagePackName: "first", ImageLink: "registry.example/first:latest",
		NameSpace: "crater-workspace", Status: model.BuildJobPending, IdempotencyKey: &key,
	}
	if err := db.Create(&first).Error; err != nil {
		t.Fatalf("insert first idempotency key: %v", err)
	}
	second := first
	second.ID = 0
	second.ImagePackName = "second"
	if err := db.Create(&second).Error; err == nil {
		t.Fatal("duplicate idempotency key was accepted")
	}

	if err := migration.Rollback(db); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
	if db.Migrator().HasTable(&model.SnapshotOperation{}) {
		t.Fatal("snapshot operations table remains after rollback")
	}
}

func TestSnapshotDaemonStatusMigrationAndRollback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:snapshot_daemon_status_migration?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}

	migration := snapshotDaemonStatusMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
	if !db.Migrator().HasTable(&model.SnapshotDaemonStatus{}) {
		t.Fatal("snapshot daemon status table is missing")
	}
	for _, field := range []string{"NodeName", "DaemonVersion", "Mode", "LastHeartbeatAt"} {
		if !db.Migrator().HasColumn(&model.SnapshotDaemonStatus{}, field) {
			t.Fatalf("snapshot daemon status is missing %s", field)
		}
	}

	first := model.SnapshotDaemonStatus{
		NodeName: "node-a", DaemonVersion: "v1", Mode: "capture", LastHeartbeatAt: time.Now().UTC(),
	}
	if err := db.Create(&first).Error; err != nil {
		t.Fatalf("create first node status: %v", err)
	}
	duplicate := model.SnapshotDaemonStatus{
		NodeName: "node-a", DaemonVersion: "v2", Mode: "capture", LastHeartbeatAt: time.Now().UTC(),
	}
	if err := db.Create(&duplicate).Error; err == nil {
		t.Fatal("duplicate node name was accepted")
	}

	if err := migration.Rollback(db); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
	if db.Migrator().HasTable(&model.SnapshotDaemonStatus{}) {
		t.Fatal("snapshot daemon status table remains after rollback")
	}
}

func TestSnapshotDaemonStatusMigrationUpgradesLegacyTable(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:snapshot_daemon_status_legacy_upgrade?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.Exec(
		`CREATE TABLE snapshot_agent_statuses (id integer primary key, node_name text unique, agent_version text, mode text, last_heartbeat_at datetime, created_at datetime, updated_at datetime)`,
	).Error; err != nil {
		t.Fatalf("create legacy snapshot_agent_statuses: %v", err)
	}
	if err := db.Exec(
		`INSERT INTO snapshot_agent_statuses (node_name, agent_version, mode, last_heartbeat_at) VALUES ('node-legacy', 'v0', 'observe', '2026-11-18 12:00:00')`,
	).Error; err != nil {
		t.Fatalf("seed legacy snapshot_agent_statuses: %v", err)
	}
	migration := snapshotDaemonStatusMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate from legacy table: %v", err)
	}
	var migrated model.SnapshotDaemonStatus
	if err := db.Where("node_name = ?", "node-legacy").First(&migrated).Error; err != nil {
		t.Fatalf("load migrated legacy row: %v", err)
	}
	if migrated.DaemonVersion != "v0" || migrated.Mode != "observe" {
		t.Fatalf("migrated legacy row = %+v, want v0/observe", migrated)
	}
}

//nolint:gocyclo // One integration test verifies forward, repeated, rollback, and repeated rollback behavior.
func TestModelDatasetSourceMigrationAndRollback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:model_dataset_source_migration?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	for _, statement := range []string{
		`CREATE TABLE datasets (id integer primary key, name text, url text, type text)`,
		`CREATE TABLE model_downloads (id integer primary key, name text, path text, category text)`,
	} {
		if err := db.Exec(statement).Error; err != nil {
			t.Fatalf("create legacy table: %v", err)
		}
	}

	migration := modelDatasetSourceMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
	for _, table := range []any{&model.ModelDatasetSource{}, &model.ModelDatasetDiscovery{}} {
		if !db.Migrator().HasTable(table) {
			t.Fatalf("missing migrated table %T", table)
		}
	}
	for table, value := range map[string]any{
		"datasets":        &model.Dataset{},
		"model_downloads": &model.ModelDownload{},
	} {
		if !db.Table(table).Migrator().HasColumn(value, "ModelDatasetSourceID") {
			t.Fatalf("%s is missing model_dataset_source_id", table)
		}
	}

	if err := migration.Rollback(db); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
	if db.Migrator().HasTable(&model.ModelDatasetSource{}) || db.Migrator().HasTable(&model.ModelDatasetDiscovery{}) {
		t.Fatal("source or discovery table remains after rollback")
	}
	if db.Table("datasets").Migrator().HasColumn(&model.Dataset{}, "ModelDatasetSourceID") {
		t.Fatal("datasets.model_dataset_source_id remains after rollback")
	}
	if db.Table("model_downloads").Migrator().HasColumn(&model.ModelDownload{}, "ModelDatasetSourceID") {
		t.Fatal("model_downloads.model_dataset_source_id remains after rollback")
	}
}

//nolint:gocyclo // One integration test verifies creation, backfill, idempotency, and rollback.
func TestModelDownloadSubmissionMigrationAndRollback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:model_download_submission_migration?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(&model.ModelDownload{}); err != nil {
		t.Fatalf("create model download table: %v", err)
	}
	active := model.ModelDownload{
		Name: "owner/active", Source: model.ModelSourceModelScope,
		Category: model.DownloadCategoryModel, Revision: "main", Path: "public/Models/owner/active",
		Status: model.ModelDownloadStatusDownloading, CreatorID: 7,
	}
	if err := db.Create(&active).Error; err != nil {
		t.Fatalf("seed active download: %v", err)
	}
	migration := modelDownloadSubmissionMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
	if !db.Migrator().HasTable(&model.ModelDownloadSubmission{}) {
		t.Fatal("model download submission table was not created")
	}
	for _, field := range []string{"Status", "CompletedAt"} {
		if !db.Migrator().HasColumn(&model.ModelDownloadSubmission{}, field) {
			t.Fatalf("model download submission table is missing %s", field)
		}
	}
	var reservations []model.ModelDownloadSubmission
	if err := db.Where("model_download_id = ?", active.ID).Find(&reservations).Error; err != nil {
		t.Fatal(err)
	}
	if len(reservations) != 1 || reservations[0].UserID != active.CreatorID ||
		reservations[0].Status != model.ModelDownloadSubmissionReserved {
		t.Fatalf("active-download backfill = %+v, want one creator reservation", reservations)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
	if db.Migrator().HasTable(&model.ModelDownloadSubmission{}) {
		t.Fatal("model download submission table remains after rollback")
	}
}

func TestStorageQuotaMigrationAndRollback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file:storage_quota_migration?mode=memory&cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.Exec(`CREATE TABLE users (
		id integer primary key,
		created_at datetime,
		updated_at datetime,
		deleted_at datetime,
		name text,
		space text
	)`).Error; err != nil {
		t.Fatalf("create legacy users table: %v", err)
	}

	migration := storageQuotaMigration()
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := migration.Migrate(db); err != nil {
		t.Fatalf("idempotent migrate: %v", err)
	}
	if !db.Table("users").Migrator().HasColumn(&model.User{}, "SpaceQuota") {
		t.Fatal("users.space_quota was not created")
	}
	if !db.Migrator().HasTable(&model.UserSpaceSize{}) {
		t.Fatal("user_space_sizes was not created")
	}

	if err := migration.Rollback(db); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if err := migration.Rollback(db); err != nil {
		t.Fatalf("idempotent rollback: %v", err)
	}
	if db.Table("users").Migrator().HasColumn(&model.User{}, "SpaceQuota") {
		t.Fatal("users.space_quota remains after rollback")
	}
	if db.Migrator().HasTable(&model.UserSpaceSize{}) {
		t.Fatal("user_space_sizes remains after rollback")
	}
}
