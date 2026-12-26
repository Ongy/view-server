use serde::{Deserialize, Serialize};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoSource {
    YouTube,
    Twitch,
    DirectVideo,
    Jellyfin,
}

/// Validates an HTTP(S) URL and classifies it into YouTube, Twitch, or DirectVideo.
///
/// The original URL string (trimmed) is preserved so YouTube and Twitch open
/// directly on their native sites with timestamps/shorts/live paths intact.
pub fn classify_url(raw: &str) -> Result<(String, VideoSource), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("URL must not be empty".to_string());
    }

    let parsed = Url::parse(trimmed).map_err(|e| format!("Invalid URL: {e}"))?;

    match parsed.scheme() {
        "http" | "https" => {}
        other => return Err(format!("Unsupported URL scheme '{other}'; use http or https")),
    }

    let host = parsed
        .host_str()
        .ok_or_else(|| "URL must contain a valid host".to_string())?
        .to_ascii_lowercase();

    let source = if is_host_or_subdomain(&host, "youtube.com") || host == "youtu.be" {
        VideoSource::YouTube
    } else if is_host_or_subdomain(&host, "twitch.tv") {
        VideoSource::Twitch
    } else {
        VideoSource::DirectVideo
    };

    Ok((trimmed.to_string(), source))
}

fn is_host_or_subdomain(host: &str, domain: &str) -> bool {
    host == domain || host.ends_with(&format!(".{domain}"))
}

/// Returns true when the given Twitch URL points to a VOD or clip (which can end naturally)
/// rather than a live channel stream.
#[allow(dead_code)]
pub fn is_twitch_vod_or_clip(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw.trim()) else {
        return false;
    };
    let host = parsed
        .host_str()
        .map(|h| h.to_ascii_lowercase())
        .unwrap_or_default();
    if host == "clips.twitch.tv" {
        return true;
    }
    if is_host_or_subdomain(&host, "twitch.tv") {
        let path = parsed.path().to_ascii_lowercase();
        return path.starts_with("/videos/") || path.contains("/clip/");
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_youtube_variants() {
        let cases = [
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42s",
            "https://youtube.com/watch?v=dQw4w9WgXcQ",
            "https://m.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://music.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://youtu.be/dQw4w9WgXcQ?t=10",
            "https://www.youtube.com/shorts/abcdefghijk",
            "https://www.youtube.com/live/abcdefghijk",
        ];
        for raw in cases {
            let (url, source) = classify_url(raw).expect("should parse");
            assert_eq!(url, raw);
            assert_eq!(source, VideoSource::YouTube, "failed for {raw}");
        }
    }

    #[test]
    fn classifies_twitch_variants_and_vod_detection() {
        let live = "https://www.twitch.tv/somechannel";
        let (url, source) = classify_url(live).unwrap();
        assert_eq!(url, live);
        assert_eq!(source, VideoSource::Twitch);
        assert!(!is_twitch_vod_or_clip(live));

        let vod = "https://www.twitch.tv/videos/123456789";
        let (_, source) = classify_url(vod).unwrap();
        assert_eq!(source, VideoSource::Twitch);
        assert!(is_twitch_vod_or_clip(vod));

        let clip = "https://clips.twitch.tv/FunnyClipSlug";
        let (_, source) = classify_url(clip).unwrap();
        assert_eq!(source, VideoSource::Twitch);
        assert!(is_twitch_vod_or_clip(clip));

        let channel_clip = "https://www.twitch.tv/somechannel/clip/FunnyClipSlug";
        let (_, source) = classify_url(channel_clip).unwrap();
        assert_eq!(source, VideoSource::Twitch);
        assert!(is_twitch_vod_or_clip(channel_clip));
    }

    #[test]
    fn classifies_direct_video_urls() {
        for raw in [
            "https://example.com/videos/demo.mp4",
            "http://192.168.1.10:8080/media/movie.webm",
            "https://cdn.example.org/notyoutube.com/file.mp4",
        ] {
            let (url, source) = classify_url(raw).unwrap();
            assert_eq!(url, raw);
            assert_eq!(source, VideoSource::DirectVideo, "failed for {raw}");
        }
    }

    #[test]
    fn rejects_invalid_or_non_http_urls() {
        for raw in [
            "",
            "   ",
            "not a url",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "ftp://example.com/video.mp4",
        ] {
            assert!(classify_url(raw).is_err(), "expected error for {raw:?}");
        }
    }

    #[test]
    fn trims_surrounding_whitespace() {
        let (url, source) = classify_url("  https://youtu.be/abc123  ").unwrap();
        assert_eq!(url, "https://youtu.be/abc123");
        assert_eq!(source, VideoSource::YouTube);
    }
}
