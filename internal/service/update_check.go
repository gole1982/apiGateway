package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"gateway/internal/logger"
)

// -----------------------------------------------------------------------------
// 版本更新检查 —— 网关主动轮询 GitHub 最新 tag，与本地 Version 对比。
// 服务器在内网（RFC 1918），GitHub 无法主动推消息，所以由网关自己拉。
// -----------------------------------------------------------------------------

const (
	// GitHub API：列仓库所有 tag（不需要认证，匿名限额 60 次/小时）。
	// 轮询间隔 10 分钟 → 每天 144 次，远低于限额。
	githubTagsURL = "https://api.github.com/repos/gole1982/apiGateway/tags?per_page=10"
	// GitHub Release 说明：取最新 tag 对应的 release（有则带 body/changelog）。
	githubReleaseURL = "https://api.github.com/repos/gole1982/apiGateway/releases/latest"
	checkInterval    = 10 * time.Minute
	requestTimeout   = 10 * time.Second
)

// UpdateInfo 是 /api/update/check 返回给前端的结构。
type UpdateInfo struct {
	CurrentVersion  string `json:"current_version"` // 本地运行版本（ldflags 注入）
	LatestVersion   string `json:"latest_version"`  // GitHub 最新 tag（去掉 v 前缀）
	UpdateAvailable bool   `json:"update_available"`
	ReleaseNotes    string `json:"release_notes,omitempty"` // release body（markdown）
	ReleaseURL      string `json:"release_url,omitempty"`   // GitHub release 页面
	CheckedAt       string `json:"checked_at"`              // 上次检查时间（RFC3339）
	// 以下用于前端展示更新日志（从当前版本到最新版本之间的 commit 列表）
	Commits     []CommitInfo `json:"commits,omitempty"`
	Updating    bool         `json:"updating"`               // 正在执行更新
	UpdateError string       `json:"update_error,omitempty"` // 上次更新失败原因
	UpdateMode  string       `json:"update_mode"`            // "container" | "local"
}

// CommitInfo 简要展示两个版本之间的提交。
type CommitInfo struct {
	SHA     string `json:"sha"`
	Message string `json:"message"`
	Date    string `json:"date"`
}

// githubTag 是 GitHub tags API 返回的单个 tag。
type githubTag struct {
	Name string `json:"name"`
}

// githubRelease 是 GitHub releases API 返回的最新 release。
type githubRelease struct {
	TagName     string `json:"tag_name"`
	Name        string `json:"name"`
	Body        string `json:"body"`
	HTMLURL     string `json:"html_url"`
	PublishedAt string `json:"published_at"`
}

var (
	updateMu     sync.RWMutex
	cachedUpdate = UpdateInfo{UpdateMode: updateModeName()}
	lastCheckErr error
	updateState  string // "" | "updating" | "failed" | "success"
	updateErrMsg string
	updateCtrl   context.CancelFunc // 更新执行上下文的 cancel（用于超时取消）
)

// startUpdateChecker 启动后台 goroutine 定时检查 GitHub 最新版本。
// 在 ServeContext 中调用（见 service.go）。
func startUpdateChecker(ctx context.Context) {
	// 立即检查一次（启动后马上知道是否需要更新）。
	doCheck()

	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			doCheck()
		}
	}
}

// doCheck 执行一次 GitHub API 轮询，更新 cachedUpdate。
func doCheck() {
	// 本地是 dev 构建时，跳过版本检查（没有有效的 tag 可比）。
	if Version == "dev" || Version == "" {
		updateMu.Lock()
		cachedUpdate = UpdateInfo{
			CurrentVersion:  Version,
			LatestVersion:   "",
			UpdateAvailable: false,
			CheckedAt:       time.Now().Format(time.RFC3339),
			UpdateMode:      updateModeName(),
		}
		updateMu.Unlock()
		return
	}

	current := normalizeVersion(Version)
	latest, releaseBody, releaseURL, err := fetchLatestRelease()
	if err != nil {
		logger.DefaultConsole().Warn("service", "[UPDATE] 版本检查失败", "err", err)
		lastCheckErr = err
		// 保留上次的缓存，不覆盖——避免网络抖动导致提示消失。
		// 但运行模式必须实时返回，容器部署不能短暂显示更新按钮。
		updateMu.Lock()
		cachedUpdate.UpdateMode = updateModeName()
		updateMu.Unlock()
		return
	}

	latestNorm := normalizeVersion(latest)
	available := compareVersions(current, latestNorm) < 0

	var commits []CommitInfo
	if available {
		commits = fetchCommits(current, latestNorm)
	}

	updateMu.Lock()
	cachedUpdate = UpdateInfo{
		CurrentVersion:  Version,
		LatestVersion:   latest,
		UpdateAvailable: available,
		ReleaseNotes:    releaseBody,
		ReleaseURL:      releaseURL,
		CheckedAt:       time.Now().Format(time.RFC3339),
		Commits:         commits,
		Updating:        updateState == "updating",
		UpdateError:     updateErrMsg,
		UpdateMode:      updateModeName(),
	}
	updateMu.Unlock()
	lastCheckErr = nil
}

// fetchLatestRelease 从 GitHub 拉最新 tag + release 说明。
// 返回 tag 名（带 v 前缀）、release body、release URL。
// fetchLatestRelease 取最新版本号 + release 说明。
//
// 权威来源是 releases/latest：ci.yml 的 tag job 每次 push master 都打新 tag，
// release job 紧跟着用同一个 tag 建 GitHub Release（softprops/action-gh-release），
// 所以两者总是同步存在。releases/latest 按发布时间排序，不受 tag 名字符串
// 顺序影响（之前直接取 tags[0]：GitHub tags API 不保证按名称排序，
// v1.9.x → v1.10.x 这类小版本进位会被它当成"变小"误判）。
//
// 只有 releases/latest 返回非 200（历史仓库有 tag 但从未建过 release）时才
// 退回 tags 列表，且退回路径按 compareVersions 取最大值，而不是信任数组顺序。
func fetchLatestRelease() (tag, body, url string, err error) {
	client := &http.Client{Timeout: requestTimeout}

	releaseResp, rerr := client.Get(githubReleaseURL)
	if rerr == nil {
		defer releaseResp.Body.Close()
		if releaseResp.StatusCode == 200 {
			var rel githubRelease
			if json.NewDecoder(io.LimitReader(releaseResp.Body, 1<<20)).Decode(&rel) == nil && rel.TagName != "" {
				return rel.TagName, rel.Body, rel.HTMLURL, nil
			}
		}
	}

	// 退回：无 release 时从 tags 列表里按版本号取最大值。
	resp, err := client.Get(githubTagsURL)
	if err != nil {
		return "", "", "", fmt.Errorf("获取 tags 失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", "", "", fmt.Errorf("tags API 返回 HTTP %d", resp.StatusCode)
	}
	var tags []githubTag
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tags); err != nil {
		return "", "", "", fmt.Errorf("解析 tags 响应失败: %w", err)
	}
	if len(tags) == 0 {
		return "", "", "", fmt.Errorf("仓库没有任何 tag")
	}
	tag = tags[0].Name
	best := normalizeVersion(tag)
	for _, t := range tags[1:] {
		if v := normalizeVersion(t.Name); compareVersions(v, best) > 0 {
			best = v
			tag = t.Name
		}
	}
	return tag, "", "", nil
}

// fetchCommits 拉取两个 tag 之间的提交（用 compare API）。
// 只取前 20 条用于前端展示。
func fetchCommits(from, to string) []CommitInfo {
	// GitHub compare API: ...from...to... （都需要带 v 前缀）
	fromTag := ensureVPrefix(from)
	toTag := ensureVPrefix(to)
	url := fmt.Sprintf("https://api.github.com/repos/gole1982/apiGateway/compare/%s...%s?per_page=20", fromTag, toTag)

	client := &http.Client{Timeout: requestTimeout}
	resp, err := client.Get(url)
	if err != nil {
		return nil
	}
	defer resp.Body.Close() // 非 200 分支此前漏了 Close，连接会一直占着
	if resp.StatusCode != 200 {
		return nil
	}

	var cmp struct {
		Commits []struct {
			SHA    string `json:"sha"`
			Commit struct {
				Message string `json:"message"`
				Author  struct {
					Date string `json:"date"`
				} `json:"author"`
			} `json:"commit"`
		} `json:"commits"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&cmp) != nil {
		return nil
	}

	var result []CommitInfo
	for _, c := range cmp.Commits {
		// 只取 commit message 第一行
		msg := c.Commit.Message
		if idx := strings.IndexByte(msg, '\n'); idx > 0 {
			msg = msg[:idx]
		}
		shortSHA := c.SHA
		if len(shortSHA) > 7 {
			shortSHA = shortSHA[:7]
		}
		result = append(result, CommitInfo{
			SHA:     shortSHA,
			Message: msg,
			Date:    c.Commit.Author.Date,
		})
	}
	return result
}

// normalizeVersion 去掉 v 前缀，返回纯数字版本号。
// "v1.6.20261004" → "1.6.20261004"
// "1.6.20261004"  → "1.6.20261004"
// "v1.6.20261004-2-gabc" → "1.6.20261004" （git describe 的后缀截掉）
func normalizeVersion(v string) string {
	v = strings.TrimPrefix(v, "v")
	// git describe 格式：v1.6.20261004-2-gabc1234 → 取第一个 - 之前
	if idx := strings.IndexByte(v, '-'); idx > 0 {
		v = v[:idx]
	}
	return v
}

func ensureVPrefix(v string) string {
	if !strings.HasPrefix(v, "v") {
		return "v" + v
	}
	return v
}

// compareVersions 比较两个版本字符串。
// 返回 -1 (a<b), 0 (a==b), 1 (a>b)。
// 版本格式：major.minor.yyyymmdd，例如 1.6.20261004
func compareVersions(a, b string) int {
	pa := strings.Split(a, ".")
	pb := strings.Split(b, ".")
	maxLen := len(pa)
	if len(pb) > maxLen {
		maxLen = len(pb)
	}
	for i := 0; i < maxLen; i++ {
		var na, nb int
		if i < len(pa) {
			fmt.Sscanf(pa[i], "%d", &na)
		}
		if i < len(pb) {
			fmt.Sscanf(pb[i], "%d", &nb)
		}
		if na < nb {
			return -1
		}
		if na > nb {
			return 1
		}
	}
	return 0
}

// getUpdateInfo 返回当前缓存的更新信息（线程安全）。
func getUpdateInfo() UpdateInfo {
	updateMu.RLock()
	defer updateMu.RUnlock()
	info := cachedUpdate
	info.UpdateMode = updateModeName()
	info.Updating = updateState == "updating"
	info.UpdateError = updateErrMsg
	return info
}

func updateModeName() string {
	if isContainerEnv() {
		return "container"
	}
	return "local"
}

// updateInProgress 供 handler 在真正触发前快速判断，避免对一个已在跑的更新
// 仍回 {"accepted":true}——那会让用户以为点了第二次也生效，实际上
// applyUpdate 内部会直接丢弃这第二次调用。
func updateInProgress() bool {
	updateMu.RLock()
	defer updateMu.RUnlock()
	return updateState == "updating"
}

// applyUpdate 执行版本更新。
//
// 容器镜像只包含 /app/gateway，既没有 bash/update.sh，也不能直接访问宿主机。
// 容器内的一键更新因此必须由服务器管理员在宿主机执行 update.sh；面板只负责
// 明确告知这个限制，不再返回“已触发”的假成功。宿主机直运时才执行本地脚本。
func applyUpdate() error {
	updateMu.Lock()
	if updateState == "updating" {
		updateMu.Unlock()
		return fmt.Errorf("更新正在进行中")
	}

	if isContainerEnv() {
		msg := "容器部署无法从面板直接更新：请在服务器仓库目录执行 bash update.sh（或 docker compose pull && docker compose up -d）"
		updateState = "failed"
		updateErrMsg = msg
		updateMu.Unlock()
		logger.DefaultConsole().Warn("service", "[UPDATE] 容器内拒绝更新", "err", msg)
		return fmt.Errorf("%s", msg)
	}

	updateState = "updating"
	updateErrMsg = ""
	updateMu.Unlock()

	defer func() {
		updateMu.Lock()
		if updateState == "updating" {
			updateState = ""
		}
		updateMu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	updateMu.Lock()
	updateCtrl = cancel
	updateMu.Unlock()

	// 宿主机直运时执行仓库根目录的 update.sh。脚本路径按可执行文件所在目录
	// 解析，不依赖进程的当前工作目录——用服务管理器/计划任务启动时 cwd 常常
	// 不是仓库根目录（proxy.cfg 的加载走的也是这同一条约定：与 gateway.exe
	// 同目录）。拿不到可执行文件路径时退回旧的相对路径行为。
	scriptDir := "."
	if exePath, eerr := os.Executable(); eerr == nil {
		scriptDir = filepath.Dir(exePath)
	} else {
		logger.DefaultConsole().Warn("service", "[UPDATE] os.Executable 失败，update.sh 按进程当前目录解析",
			"error", eerr.Error())
	}
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(scriptDir, "update.sh"))
	cmd.Dir = scriptDir
	output, err := cmd.CombinedOutput()
	if err != nil {
		outputText := strings.TrimSpace(string(output))
		updateMu.Lock()
		updateState = "failed"
		updateErrMsg = fmt.Sprintf("更新失败: %v\n输出: %s", err, outputText)
		updateMu.Unlock()
		logger.DefaultConsole().Error("service", "[UPDATE] 更新失败", "err", err, "output", outputText)
		return fmt.Errorf("%s", updateErrMsg)
	}

	updateMu.Lock()
	updateState = "success"
	updateMu.Unlock()
	logger.DefaultConsole().Info("service", "[UPDATE] 更新成功", "output", strings.TrimSpace(string(output)))
	return nil
}
