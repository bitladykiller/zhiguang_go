import { useEffect, useRef, useState } from "react";
import { requestJson } from "@/services/apiClient";

export default function PostVideo({ post }: { post: string }) {
  const [url, setURL] = useState("");
  const resumed = useRef(false);
  const position = useRef(0);
  const alive = useRef(false);
  const playback = `/api/v1/knowposts/${encodeURIComponent(post)}/video/playback`;

  useEffect(() => {
    const controller = new AbortController();
    alive.current = true;
    void requestJson<{ url: string }>(playback, { signal: controller.signal })
      .then((result) => { if (!controller.signal.aborted) setURL(result.url); })
      .catch(() => undefined);
    return () => {
      alive.current = false;
      controller.abort();
    };
  }, [playback]);

  if (!url) return null;
  return <video
    aria-label="知文视频"
    controls
    preload="metadata"
    src={url}
    style={{ display: "block", width: "100%", maxHeight: "70vh", marginBlock: "1rem", background: "black" }}
    onLoadedMetadata={(event) => {
      if (position.current > 0) event.currentTarget.currentTime = position.current;
    }}
    onError={(event) => {
      if (resumed.current) return;
      resumed.current = true;
      position.current = event.currentTarget.currentTime;
      void requestJson<{ url: string }>(playback)
        .then((result) => { if (alive.current) setURL(result.url); })
        .catch(() => { if (alive.current) setURL(""); });
    }}
  />;
}
