package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

var (
	zstdOnce    sync.Once
	zstdEncoder *zstd.Encoder
	zstdDecoder *zstd.Decoder
)

func initZstd() {
	zstdOnce.Do(func() {
		zstdEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
		zstdDecoder, _ = zstd.NewReader(nil)
	})
}

// CompressMediaStreams 将精简后的 MediaStream 列表序列化并以 zstd 压缩（单条典型 <400B）。
func CompressMediaStreams(streams []domain.MediaStream) ([]byte, error) {
	initZstd()
	if len(streams) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(streams)
	if err != nil {
		return nil, err
	}
	return zstdEncoder.EncodeAll(raw, make([]byte, 0, len(raw)/2)), nil
}

// DecompressMediaStreams 解压 strm_mediainfo_cache.media_streams_zst。
func DecompressMediaStreams(compressed []byte) ([]domain.MediaStream, error) {
	initZstd()
	if len(compressed) == 0 {
		return nil, nil
	}
	raw, err := zstdDecoder.DecodeAll(compressed, nil)
	if err != nil {
		return nil, err
	}
	var streams []domain.MediaStream
	if err := json.Unmarshal(raw, &streams); err != nil {
		return nil, err
	}
	return streams, nil
}

// ==================== StrmRecord (实现 domain.StrmMetaStore) ====================

const strmRecordCols = `id, strm_path, media_rel_path, storage_slug, remote_file_id, pick_code, share_code, share_receive_code, cloud_path, file_size, sha1, source, transfer_id, cloud_uploaded, play_ok_count, play_fail_count, last_play_at, updated_at`

func scanStrmRecord(row interface{ Scan(...any) error }) (*domain.StrmRecord, error) {
	var r domain.StrmRecord
	var remoteID, pickCode, shareCode, shareRecv, sha1, source sql.NullString
	var transferID sql.NullInt64
	var lastPlayAt sql.NullTime
	var updatedAt sql.NullTime
	err := row.Scan(
		&r.ID, &r.StrmPath, &r.MediaRelPath, &r.StorageSlug,
		&remoteID, &pickCode, &shareCode, &shareRecv, &r.CloudPath,
		&r.FileSize, &sha1, &source, &transferID, &r.CloudUploaded,
		&r.PlayOKCount, &r.PlayFailCount, &lastPlayAt, &updatedAt,
	)
	if err != nil {
		return nil, err
	}
	r.RemoteFileID = remoteID.String
	r.PickCode = pickCode.String
	r.ShareCode = shareCode.String
	r.ShareReceiveCode = shareRecv.String
	r.SHA1 = sha1.String
	r.Source = source.String
	if transferID.Valid {
		v := transferID.Int64
		r.TransferID = &v
	}
	if lastPlayAt.Valid {
		t := lastPlayAt.Time
		r.LastPlayAt = &t
	}
	if updatedAt.Valid {
		r.UpdatedAt = updatedAt.Time
	}
	return &r, nil
}

// GetStrmByPath 按 strm_path 精确查询 STRM 记录。
func (d *DB) GetStrmByPath(ctx context.Context, strmPath string) (*domain.StrmRecord, error) {
	r, err := scanStrmRecord(d.QueryRow(ctx, `SELECT `+strmRecordCols+` FROM strm_record WHERE strm_path = ? LIMIT 1`, strmPath))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

// ListStrmByPathPrefix 查询路径本身或该目录下所有 STRM 记录（支持 Emby 整剧/整季/电影目录同步删除）。
// SQLite 默认 BINARY 排序规则下使用严格前缀范围 (>= p+"/" AND < p+"0") 命中 strm_path 唯一索引；
// PostgreSQL 兼容任意 locale 排序规则，使用严格转义的 LIKE ESCAPE '\' 避免非 C 排序规则下 '0' 排在字母/中文之前导致返回 0 行。
func (d *DB) ListStrmByPathPrefix(ctx context.Context, pathPrefix string) ([]domain.StrmRecord, error) {
	p := strings.TrimRight(strings.TrimSpace(pathPrefix), "/")
	if p == "" {
		return nil, nil
	}
	var (
		rows *sql.Rows
		err  error
	)
	if d.Dialect == DialectSQLite {
		rows, err = d.Query(ctx,
			`SELECT `+strmRecordCols+` FROM strm_record WHERE strm_path = ? OR (strm_path >= ? AND strm_path < ?) ORDER BY id ASC LIMIT 500`,
			p, p+"/", p+"0",
		)
	} else {
		escaped := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(p)
		rows, err = d.Query(ctx,
			`SELECT `+strmRecordCols+` FROM strm_record WHERE strm_path = ? OR strm_path LIKE ? ESCAPE '\' ORDER BY id ASC LIMIT 500`,
			p, escaped+"/%",
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.StrmRecord, 0)
	for rows.Next() {
		r, serr := scanStrmRecord(rows)
		if serr != nil {
			return nil, serr
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, rows.Err()
}

// GetStrmByRelPath 按 media_rel_path 查询最新一条 STRM 记录。
func (d *DB) GetStrmByRelPath(ctx context.Context, mediaRelPath string) (*domain.StrmRecord, error) {
	r, err := scanStrmRecord(d.QueryRow(ctx, `SELECT `+strmRecordCols+` FROM strm_record WHERE media_rel_path = ? ORDER BY id DESC LIMIT 1`, mediaRelPath))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

// GetStrmByPickCode 按 (storage_slug, pick_code) 查询 STRM 记录。
func (d *DB) GetStrmByPickCode(ctx context.Context, storageSlug, pickCode string) (*domain.StrmRecord, error) {
	r, err := scanStrmRecord(d.QueryRow(ctx, `SELECT `+strmRecordCols+` FROM strm_record WHERE storage_slug = ? AND pick_code = ? ORDER BY id DESC LIMIT 1`, storageSlug, pickCode))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

// GetStrmByTransferID 按 transfer_id 查询关联的 STRM 记录。
func (d *DB) GetStrmByTransferID(ctx context.Context, transferID int64) (*domain.StrmRecord, error) {
	r, err := scanStrmRecord(d.QueryRow(ctx, `SELECT `+strmRecordCols+` FROM strm_record WHERE transfer_id = ? ORDER BY id DESC LIMIT 1`, transferID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

const upsertStrmRecordSQL = `
	INSERT INTO strm_record (
		strm_path, media_rel_path, storage_slug, remote_file_id, pick_code,
		share_code, share_receive_code, cloud_path, file_size, sha1,
		source, transfer_id, cloud_uploaded, mediainfo_status, updated_at
	) VALUES (
		?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
		COALESCE((
			SELECT c.probe_status FROM strm_mediainfo_cache c
			WHERE c.media_rel_path = ? AND ? != ''
			  AND (? = '' OR c.pick_code = '' OR c.pick_code = ?)
			ORDER BY CASE c.probe_status WHEN 'ready' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END ASC, c.id DESC
			LIMIT 1
		), 'pending'),
		?
	)
	ON CONFLICT(strm_path) DO UPDATE SET
		media_rel_path = excluded.media_rel_path,
		storage_slug = excluded.storage_slug,
		remote_file_id = excluded.remote_file_id,
		pick_code = excluded.pick_code,
		share_code = excluded.share_code,
		share_receive_code = excluded.share_receive_code,
		cloud_path = excluded.cloud_path,
		file_size = excluded.file_size,
		sha1 = excluded.sha1,
		source = excluded.source,
		transfer_id = COALESCE(excluded.transfer_id, strm_record.transfer_id),
		cloud_uploaded = excluded.cloud_uploaded,
		mediainfo_status = excluded.mediainfo_status,
		updated_at = excluded.updated_at
`

// UpsertStrmRecord 写入或更新 strm_record（强断言 cloud_path 严禁写入 HTTP/HTTPS URL）。
func (d *DB) UpsertStrmRecord(ctx context.Context, rec *domain.StrmRecord) error {
	if rec == nil {
		return errors.New("strm_record 不能为空")
	}
	if err := domain.AssertNotHTTPURL(rec.CloudPath); err != nil {
		return err
	}
	if rec.StorageSlug == "" {
		rec.StorageSlug = "u115"
	}
	if rec.Source == "" {
		rec.Source = "organize"
	}
	now := time.Now().UTC()
	rec.UpdatedAt = now

	var tid sql.NullInt64
	if rec.TransferID != nil {
		tid = sql.NullInt64{Int64: *rec.TransferID, Valid: true}
	}

	_, err := d.Exec(ctx, upsertStrmRecordSQL,
		rec.StrmPath, rec.MediaRelPath, rec.StorageSlug, rec.RemoteFileID, rec.PickCode,
		rec.ShareCode, rec.ShareReceiveCode, rec.CloudPath, rec.FileSize, rec.SHA1,
		rec.Source, tid, rec.CloudUploaded,
		rec.MediaRelPath, rec.MediaRelPath, rec.PickCode, rec.PickCode,
		now,
	)
	return err
}

// UpsertStrmRecordsBatch 分批（每批最多 500 行单事务）批量写入 strm_record，用于全量 STRM 扫描避免数万次单行事务。
func (d *DB) UpsertStrmRecordsBatch(ctx context.Context, recs []*domain.StrmRecord) error {
	if len(recs) == 0 {
		return nil
	}
	const chunkSize = 500
	now := time.Now().UTC()
	for start := 0; start < len(recs); start += chunkSize {
		end := start + chunkSize
		if end > len(recs) {
			end = len(recs)
		}
		batch := recs[start:end]
		if err := d.WithTx(ctx, func(tx *Tx) error {
			stmt, err := tx.raw.PrepareContext(ctx, d.Rebind(upsertStrmRecordSQL))
			if err != nil {
				return err
			}
			defer stmt.Close()
			for _, rec := range batch {
				if rec == nil {
					continue
				}
				if err := domain.AssertNotHTTPURL(rec.CloudPath); err != nil {
					return err
				}
				if rec.StorageSlug == "" {
					rec.StorageSlug = "u115"
				}
				if rec.Source == "" {
					rec.Source = "organize"
				}
				rec.UpdatedAt = now
				var tid sql.NullInt64
				if rec.TransferID != nil {
					tid = sql.NullInt64{Int64: *rec.TransferID, Valid: true}
				}
				if _, err := stmt.ExecContext(ctx,
					rec.StrmPath, rec.MediaRelPath, rec.StorageSlug, rec.RemoteFileID, rec.PickCode,
					rec.ShareCode, rec.ShareReceiveCode, rec.CloudPath, rec.FileSize, rec.SHA1,
					rec.Source, tid, rec.CloudUploaded,
					rec.MediaRelPath, rec.MediaRelPath, rec.PickCode, rec.PickCode,
					now,
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// DeleteStrmByPath 删除指定 strm_path 记录。
func (d *DB) DeleteStrmByPath(ctx context.Context, strmPath string) error {
	_, err := d.Exec(ctx, `DELETE FROM strm_record WHERE strm_path = ?`, strmPath)
	return err
}

// RecordStrmPlayOutcome 更新 STRM 播放健康统计（供 StrmPlayHealth 巡检使用）。
func (d *DB) RecordStrmPlayOutcome(ctx context.Context, strmPath string, ok bool) error {
	now := time.Now().UTC()
	if ok {
		_, err := d.Exec(ctx, `UPDATE strm_record SET play_ok_count = play_ok_count + 1, last_play_at = ?, updated_at = ? WHERE strm_path = ?`, now, now, strmPath)
		return err
	}
	_, err := d.Exec(ctx, `UPDATE strm_record SET play_fail_count = play_fail_count + 1, last_play_at = ?, updated_at = ? WHERE strm_path = ?`, now, now, strmPath)
	return err
}

// RecordStrmPlayOutcomesBatch 在单个 SQLite 事务内批量落盘内存缓冲的播放成功/失败计数，避免 /redirect 同步写库阻塞。
func (d *DB) RecordStrmPlayOutcomesBatch(ctx context.Context, deltas []domain.StrmPlayOutcomeDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	now := time.Now().UTC()
	return d.WithTx(ctx, func(tx *Tx) error {
		stmt, err := tx.raw.PrepareContext(ctx, d.Rebind(`UPDATE strm_record SET play_ok_count = play_ok_count + ?, play_fail_count = play_fail_count + ?, last_play_at = ?, updated_at = ? WHERE strm_path = ?`))
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, item := range deltas {
			if item.StrmPath == "" || (item.OKDelta == 0 && item.FailDelta == 0) {
				continue
			}
			ts := item.LastPlayAt
			if ts.IsZero() {
				ts = now
			}
			if _, err := stmt.ExecContext(ctx, item.OKDelta, item.FailDelta, ts, now, item.StrmPath); err != nil {
				return err
			}
		}
		return nil
	})
}

// ==================== StrmMediaInfoCache ====================

const strmMediaInfoCols = `id, storage_slug, media_key, media_rel_path, pick_code, file_size, container, runtime_ticks, video_range, dv_profile, media_streams_zst, probed_source, probe_status, last_error, updated_at`

func scanStrmMediaInfo(row interface{ Scan(...any) error }) (*domain.StrmMediaInfo, error) {
	var info domain.StrmMediaInfo
	var relPath, pickCode, container, videoRange, dvProfile, probedSource, probeStatus, lastErr sql.NullString
	var compressed []byte
	var updatedAt sql.NullTime
	err := row.Scan(
		&info.ID, &info.StorageSlug, &info.MediaKey, &relPath, &pickCode,
		&info.FileSize, &container, &info.RuntimeTicks, &videoRange, &dvProfile,
		&compressed, &probedSource, &probeStatus, &lastErr, &updatedAt,
	)
	if err != nil {
		return nil, err
	}
	info.MediaRelPath = relPath.String
	info.PickCode = pickCode.String
	info.Container = container.String
	info.VideoRange = videoRange.String
	info.DVProfile = dvProfile.String
	info.ProbedSource = probedSource.String
	info.ProbeStatus = probeStatus.String
	info.LastError = lastErr.String
	if updatedAt.Valid {
		info.UpdatedAt = updatedAt.Time
	}
	if len(compressed) > 0 {
		streams, err := DecompressMediaStreams(compressed)
		if err != nil {
			return nil, fmt.Errorf("解压 media_streams_zst 失败: %w", err)
		}
		info.Streams = streams
	}
	return &info, nil
}

// GetStrmMediaInfo 按 (storage_slug, media_key) 读取并解压 MediaInfo 缓存。
func (d *DB) GetStrmMediaInfo(ctx context.Context, storageSlug, mediaKey string) (*domain.StrmMediaInfo, error) {
	info, err := scanStrmMediaInfo(d.QueryRow(ctx,
		`SELECT `+strmMediaInfoCols+` FROM strm_mediainfo_cache WHERE storage_slug = ? AND media_key = ? LIMIT 1`,
		storageSlug, mediaKey,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return info, err
}

// GetStrmMediaInfoByRelPath 按 media_rel_path 读取最新一条 MediaInfo 缓存。
func (d *DB) GetStrmMediaInfoByRelPath(ctx context.Context, mediaRelPath string) (*domain.StrmMediaInfo, error) {
	info, err := scanStrmMediaInfo(d.QueryRow(ctx,
		`SELECT `+strmMediaInfoCols+` FROM strm_mediainfo_cache WHERE media_rel_path = ? ORDER BY id DESC LIMIT 1`,
		mediaRelPath,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return info, err
}

// UpsertStrmMediaInfo 将 MediaStreams zstd 压缩后原子写入 strm_mediainfo_cache。
func (d *DB) UpsertStrmMediaInfo(ctx context.Context, info *domain.StrmMediaInfo) error {
	if info == nil || info.StorageSlug == "" || info.MediaKey == "" {
		return errors.New("strm_mediainfo_cache 缺少 storage_slug 或 media_key")
	}
	compressed, err := CompressMediaStreams(info.Streams)
	if err != nil {
		return fmt.Errorf("压缩 MediaStreams 失败: %w", err)
	}
	if info.ProbedSource == "" {
		info.ProbedSource = "local_ingest"
	}
	if info.ProbeStatus == "" {
		info.ProbeStatus = "ready"
	}
	now := time.Now().UTC()
	info.UpdatedAt = now

	const q = `
		INSERT INTO strm_mediainfo_cache (
			storage_slug, media_key, media_rel_path, pick_code, file_size,
			container, runtime_ticks, video_range, dv_profile, media_streams_zst,
			probed_source, probe_status, last_error, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(storage_slug, media_key) DO UPDATE SET
			media_rel_path = excluded.media_rel_path,
			pick_code = excluded.pick_code,
			file_size = excluded.file_size,
			container = excluded.container,
			runtime_ticks = excluded.runtime_ticks,
			video_range = excluded.video_range,
			dv_profile = excluded.dv_profile,
			media_streams_zst = excluded.media_streams_zst,
			probed_source = excluded.probed_source,
			probe_status = excluded.probe_status,
			last_error = excluded.last_error,
			updated_at = excluded.updated_at
	`
	_, err = d.Exec(ctx, q,
		info.StorageSlug, info.MediaKey, info.MediaRelPath, info.PickCode, info.FileSize,
		info.Container, info.RuntimeTicks, info.VideoRange, info.DVProfile, compressed,
		info.ProbedSource, info.ProbeStatus, info.LastError, now,
	)
	if err == nil && strings.TrimSpace(info.MediaRelPath) != "" {
		// 同步更新 strm_record.mediainfo_status 维护部分索引一致性（按 pick_code 精确对齐，防止旧版本探测覆盖洗版新文件）
		if strings.TrimSpace(info.PickCode) != "" {
			_, _ = d.Exec(ctx, `UPDATE strm_record SET mediainfo_status = ? WHERE media_rel_path = ? AND (pick_code = '' OR pick_code = ?)`, info.ProbeStatus, info.MediaRelPath, info.PickCode)
		} else {
			_, _ = d.Exec(ctx, `UPDATE strm_record SET mediainfo_status = ? WHERE media_rel_path = ?`, info.ProbeStatus, info.MediaRelPath)
		}
	}
	return err
}

// EnsurePendingStrmMediaInfoBatch 在单事务内批量标记未就绪条目为 pending（绝不覆盖已 ready 缓存），消除全量 STRM 扫描的 N+1 查写风暴。
func (d *DB) EnsurePendingStrmMediaInfoBatch(ctx context.Context, items []*domain.StrmMediaInfo) error {
	if len(items) == 0 {
		return nil
	}
	const chunkSize = 500
	const q = `
		INSERT INTO strm_mediainfo_cache (
			storage_slug, media_key, media_rel_path, pick_code, file_size,
			container, runtime_ticks, video_range, dv_profile, media_streams_zst,
			probed_source, probe_status, last_error, updated_at
		) VALUES (?, ?, ?, ?, ?, '', 0, '', '', NULL, ?, 'pending', '', ?)
		ON CONFLICT(storage_slug, media_key) DO UPDATE SET
			media_rel_path = excluded.media_rel_path,
			pick_code = excluded.pick_code,
			file_size = excluded.file_size,
			probed_source = excluded.probed_source,
			probe_status = 'pending',
			updated_at = excluded.updated_at
		WHERE strm_mediainfo_cache.probe_status != 'ready'
	`
	const qSyncStatus = `UPDATE strm_record SET mediainfo_status = 'pending' WHERE media_rel_path = ? AND (? = '' OR pick_code = '' OR pick_code = ?) AND mediainfo_status != 'ready' AND mediainfo_status != 'pending'`
	now := time.Now().UTC()
	for start := 0; start < len(items); start += chunkSize {
		end := start + chunkSize
		if end > len(items) {
			end = len(items)
		}
		batch := items[start:end]
		if err := d.WithTx(ctx, func(tx *Tx) error {
			stmt, err := tx.raw.PrepareContext(ctx, d.Rebind(q))
			if err != nil {
				return err
			}
			defer stmt.Close()
			syncStmt, err := tx.raw.PrepareContext(ctx, d.Rebind(qSyncStatus))
			if err != nil {
				return err
			}
			defer syncStmt.Close()
			for _, info := range batch {
				if info == nil || info.StorageSlug == "" || info.MediaKey == "" {
					continue
				}
				src := info.ProbedSource
				if src == "" {
					src = "cloud_head"
				}
				if _, err := stmt.ExecContext(ctx,
					info.StorageSlug, info.MediaKey, info.MediaRelPath, info.PickCode, info.FileSize,
					src, now,
				); err != nil {
					return err
				}
				if strings.TrimSpace(info.MediaRelPath) != "" {
					_, _ = syncStmt.ExecContext(ctx, info.MediaRelPath, info.PickCode, info.PickCode)
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// CountStrmMediaInfoStats 统计 strm_mediainfo_cache 已就绪缓存数与待探测数（含尚未建缓存的 strm_record）。
func (d *DB) CountStrmMediaInfoStats(ctx context.Context) (cached int64, pending int64, err error) {
	if err = d.QueryRow(ctx,
		`SELECT COUNT(*) FROM strm_mediainfo_cache WHERE probe_status = 'ready'`,
	).Scan(&cached); err != nil {
		return 0, 0, err
	}
	var unreadyCache int64
	if err = d.QueryRow(ctx,
		`SELECT COUNT(*) FROM strm_mediainfo_cache WHERE probe_status != 'ready'`,
	).Scan(&unreadyCache); err != nil {
		return cached, 0, err
	}
	var uncachedStrms int64
	if err = d.QueryRow(ctx,
		`SELECT COUNT(*) FROM strm_record r
		 WHERE r.media_rel_path != ''
		   AND (r.mediainfo_status = '' OR r.mediainfo_status = 'pending')
		   AND NOT EXISTS (
			 SELECT 1 FROM strm_mediainfo_cache c
			 WHERE c.media_rel_path = r.media_rel_path
		   )`,
	).Scan(&uncachedStrms); err != nil {
		return cached, unreadyCache, nil
	}
	return cached, unreadyCache + uncachedStrms, nil
}

// CountStrmRecords 返回 strm_record 表中的总记录数。
func (d *DB) CountStrmRecords(ctx context.Context) (int64, error) {
	var total int64
	if err := d.QueryRow(ctx, `SELECT COUNT(*) FROM strm_record`).Scan(&total); err != nil {
		return 0, err
	}
	return total, nil
}

// CountStrmRecordMediaInfoStats 直接基于冗余维护的 strm_record.mediainfo_status 索引列聚合统计，消除全表 LEFT JOIN 子查询。
func (d *DB) CountStrmRecordMediaInfoStats(ctx context.Context) (ready int64, pending int64, failed int64, err error) {
	const q = `
		SELECT
			COALESCE(SUM(CASE WHEN mediainfo_status = 'ready' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN mediainfo_status = '' OR mediainfo_status = 'pending' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN mediainfo_status != '' AND mediainfo_status != 'ready' AND mediainfo_status != 'pending' THEN 1 ELSE 0 END), 0)
		FROM strm_record
	`
	if err = d.QueryRow(ctx, q).Scan(&ready, &pending, &failed); err != nil {
		return 0, 0, 0, err
	}
	return ready, pending, failed, nil
}

// GetStrmByID 按主键 ID 查询单条 STRM 索引记录。
func (d *DB) GetStrmByID(ctx context.Context, id int64) (*domain.StrmRecord, error) {
	if id <= 0 {
		return nil, nil
	}
	r, err := scanStrmRecord(d.QueryRow(ctx, `SELECT `+strmRecordCols+` FROM strm_record WHERE id = ? LIMIT 1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return r, err
}

// ListPendingMediaInfoStrms 查询尚未探测或未就绪 MediaInfo 缓存的 STRM 记录（直接命中 strm_record 部分索引 ix_strm_record_pending_mi，消除 7 万行全表 Hash Join）。
func (d *DB) ListPendingMediaInfoStrms(ctx context.Context, limit int) ([]domain.StrmRecord, error) {
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	q := `
		SELECT id, strm_path, media_rel_path, storage_slug, remote_file_id, pick_code,
		       share_code, share_receive_code, cloud_path, file_size, sha1, source,
		       transfer_id, cloud_uploaded, play_ok_count, play_fail_count, last_play_at, updated_at
		FROM strm_record
		WHERE mediainfo_status = 'pending'
		  AND media_rel_path != ''
		  AND (pick_code != '' OR (share_code != '' AND remote_file_id != ''))
		ORDER BY updated_at DESC
		LIMIT ?
	`
	rows, err := d.Query(ctx, q, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.StrmRecord, 0, limit)
	for rows.Next() {
		r, serr := scanStrmRecord(rows)
		if serr != nil {
			return nil, serr
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, rows.Err()
}

// LoadAllStrmRecords 一次性批量加载全部 STRM 记录（供全盘审计内存 HashMap 差集比对，将 3.5 万次 N+1 查询降为 1 次）。
func (d *DB) LoadAllStrmRecords(ctx context.Context) ([]domain.StrmRecord, error) {
	rows, err := d.Query(ctx, `SELECT `+strmRecordCols+` FROM strm_record`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.StrmRecord, 0, 1024)
	for rows.Next() {
		r, serr := scanStrmRecord(rows)
		if serr != nil {
			return nil, serr
		}
		if r != nil {
			out = append(out, *r)
		}
	}
	return out, rows.Err()
}

// LoadAllCloudFileCache 一次性批量加载指定存储全部非目录云盘文件缓存（供全盘审计内存 Map 比对）。
func (d *DB) LoadAllCloudFileCache(ctx context.Context, storageSlug string) ([]CloudFileCacheRecord, error) {
	rows, err := d.Query(ctx, `
		SELECT `+cloudFileCacheCols+`
		FROM cloud_file_cache
		WHERE storage_slug = ? AND is_dir = ?
	`, storageSlug, false)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]CloudFileCacheRecord, 0, 1024)
	for rows.Next() {
		c, serr := scanCloudFileCache(rows)
		if serr != nil {
			return nil, serr
		}
		if c != nil {
			out = append(out, *c)
		}
	}
	return out, rows.Err()
}

// ListStrmMediaInfoStatusMap 批量查询一组 media_rel_path 对应的 MediaInfo 探测状态（ready|pending|failed）。
func (d *DB) ListStrmMediaInfoStatusMap(ctx context.Context, relPaths []string) (map[string]string, error) {
	out := make(map[string]string, len(relPaths))
	if len(relPaths) == 0 {
		return out, nil
	}
	unique := make([]any, 0, len(relPaths))
	placeholders := make([]string, 0, len(relPaths))
	seen := make(map[string]bool, len(relPaths))
	for _, rp := range relPaths {
		if rp == "" || seen[rp] {
			continue
		}
		seen[rp] = true
		unique = append(unique, rp)
		placeholders = append(placeholders, "?")
	}
	if len(unique) == 0 {
		return out, nil
	}
	q := `SELECT media_rel_path, probe_status FROM strm_mediainfo_cache WHERE media_rel_path IN (` + strings.Join(placeholders, ",") + `)`
	rows, err := d.Query(ctx, q, unique...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rp, st string
		if err := rows.Scan(&rp, &st); err == nil && rp != "" {
			out[rp] = st
		}
	}
	return out, rows.Err()
}

var _ domain.StrmMetaStore = (*DB)(nil)
