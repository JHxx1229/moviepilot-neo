package main

import (
	"bytes"
	"encoding/xml"
	"html"
	"regexp"
	"strings"

	"golang.org/x/net/html/charset"
)

var (
	reDoubanIDInLink  = regexp.MustCompile(`/(\d+)/`)
	reDoubanIDEndLink = regexp.MustCompile(`/subject/(\d+)`)
	reRatingCountLine = regexp.MustCompile(`(?is)评价数.*?<br\s*/?>`)
	reHTMLImgTag      = regexp.MustCompile(`(?is)<img[^>]*>`)
	reYear4Digits     = regexp.MustCompile(`\b(19\d{2}|20\d{2})\b`)
	reTrailingDigits  = regexp.MustCompile(`\d+$`)
)

// SavePaths 按媒体类型存放单条 RSS 配置的自定义下载保存路径（电影#电视剧#动漫）。
type SavePaths struct {
	Movie string `json:"movie,omitempty"`
	TV    string `json:"tv,omitempty"`
	Anime string `json:"anime,omitempty"`
}

// FeedSpec 表示解析后的单条 RSS 榜单配置（支持 `url;movie#tv#anime;@movies@` 与 `url;;@tv@` 语法）。
type FeedSpec struct {
	Raw              string     `json:"raw"`
	URL              string     `json:"url"`
	Label            string     `json:"label,omitempty"`
	SavePaths        *SavePaths `json:"save_paths,omitempty"`
	SubscriptionType string     `json:"subscription_type,omitempty"` // "" | "movies" | "tv"
}

// RSSItem 表示从 RSS XML 中解析出的单条影视条目。
type RSSItem struct {
	Title    string `json:"title"`
	Link     string `json:"link"`
	MType    string `json:"mtype"`
	DoubanID string `json:"doubanid,omitempty"`
	Year     string `json:"year,omitempty"`
}

// ParseFeedLine 解析单行自定义榜单配置：
//   - https://rsshub.app/douban/movie/ustop
//   - https://rsshub.app/douban/movie/ustop;/download_to_path
//   - https://rsshub.app/douban/doulist/44852852;/download_to_movies#/download_to_tv#/download_to_anime
//   - https://rsshub.app/douban/movie/ustop;/download_to_path;@movies@
//   - https://rsshub.app/douban/doulist/44852852;;@tv@
func ParseFeedLine(raw string) FeedSpec {
	line := strings.TrimSpace(raw)
	if line == "" {
		return FeedSpec{}
	}
	if !strings.Contains(line, ";") {
		return FeedSpec{Raw: line, URL: line}
	}
	parts := strings.Split(line, ";")
	addr := strings.TrimSpace(parts[0])
	saveInfo := ""
	if len(parts) > 1 {
		saveInfo = strings.TrimSpace(parts[1])
	}
	subType := ""
	if len(parts) > 2 {
		st := strings.TrimSpace(parts[2])
		if strings.HasPrefix(st, "@") && strings.HasSuffix(st, "@") && len(st) > 2 {
			subType = strings.ToLower(strings.TrimSpace(strings.Trim(st, "@")))
		}
	}

	var sp *SavePaths
	if saveInfo != "" {
		if strings.Contains(saveInfo, "#") {
			segs := strings.Split(saveInfo, "#")
			moviePath := strings.TrimSpace(segs[0])
			tvPath := ""
			if len(segs) > 1 {
				tvPath = strings.TrimSpace(segs[1])
			}
			animePath := tvPath
			if len(segs) > 2 {
				animePath = strings.TrimSpace(segs[2])
			}
			sp = &SavePaths{
				Movie: moviePath,
				TV:    tvPath,
				Anime: animePath,
			}
		} else {
			sp = &SavePaths{
				Movie: saveInfo,
				TV:    saveInfo,
				Anime: saveInfo,
			}
		}
	}

	return FeedSpec{
		Raw:              line,
		URL:              addr,
		SavePaths:        sp,
		SubscriptionType: subType,
	}
}

type xmlRSSFeed struct {
	Channel struct {
		Items []xmlRSSItem `xml:"item"`
	} `xml:"channel"`
	Items []xmlRSSItem `xml:"item"` // 兼容无 <channel> 包裹的精简 RSS
}

type xmlRSSItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	Year        string `xml:"year"`
	Type        string `xml:"type"`
}

// ParseRSSXML 解析 RSS XML 字节流，提取标题、链接、豆瓣 ID、年份与媒体类型（完整对齐原版正则清洗逻辑）。
// 启用非严格解码、HTML 命名实体表（如 &nbsp;）与非 UTF-8 字符集转换（如 GBK/GB18030）。
func ParseRSSXML(rawXML []byte) ([]RSSItem, error) {
	cleaned := bytes.TrimPrefix(rawXML, []byte{0xEF, 0xBB, 0xBF})
	var feed xmlRSSFeed
	dec := xml.NewDecoder(bytes.NewReader(cleaned))
	dec.Strict = false
	dec.Entity = xml.HTMLEntity
	dec.CharsetReader = charset.NewReaderLabel
	if err := dec.Decode(&feed); err != nil {
		return nil, err
	}
	items := feed.Channel.Items
	if len(items) == 0 {
		items = feed.Items
	}
	out := make([]RSSItem, 0, len(items))
	for _, it := range items {
		title := strings.TrimSpace(html.UnescapeString(it.Title))
		link := strings.TrimSpace(it.Link)
		if title == "" && link == "" {
			continue
		}

		doubanID := extractDoubanIDFromLink(link)
		year := strings.TrimSpace(it.Year)
		if year == "" && strings.TrimSpace(it.Description) != "" {
			desc := it.Description
			desc = reRatingCountLine.ReplaceAllString(desc, "")
			desc = reHTMLImgTag.ReplaceAllString(desc, "")
			if m := reYear4Digits.FindStringSubmatch(desc); len(m) >= 2 {
				year = m[1]
			}
		}

		out = append(out, RSSItem{
			Title:    title,
			Link:     link,
			MType:    strings.TrimSpace(it.Type),
			DoubanID: doubanID,
			Year:     year,
		})
	}
	return out, nil
}

func extractDoubanIDFromLink(link string) string {
	if link == "" {
		return ""
	}
	if m := reDoubanIDEndLink.FindStringSubmatch(link); len(m) >= 2 {
		return m[1]
	}
	if m := reDoubanIDInLink.FindStringSubmatch(link); len(m) >= 2 {
		return m[1]
	}
	return ""
}
