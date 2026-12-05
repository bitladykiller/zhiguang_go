import { useEffect, useRef, useState } from "react";
import { Pause, Play, Trash2 } from "lucide-react";
import Button from "@/components/ui/Button";
import { activeVideo, cancelVideo, uploadVideo, type UploadStatus } from "./upload";

const finished = (status?: UploadStatus) => !status || ["ready", "cancelled", "failed", "expired"].includes(status.state);

export default function VideoUpload({ post, disabled, onPending, ensureDraft, shareDraft }: {
  post?: string;
  disabled: boolean;
  onPending: (pending: boolean) => void;
  ensureDraft: () => Promise<string>;
  shareDraft: () => void;
}) {
  const [status, setStatus] = useState<UploadStatus>();
  const [file, setFile] = useState<File>();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [bytes, setBytes] = useState(0);
  const upload = useRef<AbortController>();

  useEffect(() => () => upload.current?.abort(), []);
  useEffect(() => {
    if (!post) return;
    const controller = new AbortController();
    const refresh = async () => {
      if (upload.current) return;
      try {
        const current = await activeVideo(post, controller.signal);
        if (controller.signal.aborted || upload.current) return;
        setStatus(current);
        onPending(!finished(current));
        setBytes(current?.state === "ready" ? current.size_bytes : current?.confirmed_parts.reduce(
          (total, number) => total + Math.min(current.part_size_bytes, current.size_bytes - (number - 1) * current.part_size_bytes), 0
        ) ?? 0);
      } catch (failure) {
        if (!controller.signal.aborted && !upload.current) setError(failure instanceof Error ? failure.message : "视频状态读取失败");
      }
    };
    void refresh();
    const timer = window.setInterval(() => {
      if (!upload.current && ["initializing", "completing", "verifying"].includes(status?.state ?? "")) void refresh();
    }, 1500);
    return () => { controller.abort(); window.clearInterval(timer); };
  }, [post, onPending, status?.state]);

  const start = async (selected: File) => {
    if (upload.current) return;
    const controller = new AbortController();
    upload.current = controller;
    setFile(selected);
    setBusy(true);
    setError("");
    onPending(true);
    let draft = post;
    try {
      draft = await ensureDraft();
      await uploadVideo(draft, selected, controller.signal, (current, uploaded) => {
        setStatus(current);
        setBytes(uploaded);
      });
      onPending(false);
    } catch (failure) {
      if (!controller.signal.aborted) setError(failure instanceof Error ? failure.message : "视频上传失败");
      try {
        const current = draft ? await activeVideo(draft) : undefined;
        setStatus(current);
        onPending(!finished(current));
      } catch {
        // Keep the last known pending state until the session can be checked.
      }
    } finally {
      upload.current = undefined;
      setBusy(false);
    }
  };

  const remove = async () => {
    if (!post || !status) return;
    setBusy(true);
    setError("");
    try {
      await cancelVideo(post, status.session_id);
      setStatus(undefined);
      setFile(undefined);
      setBytes(0);
      onPending(false);
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : "取消视频失败");
    } finally {
      setBusy(false);
    }
  };

  const labels: Record<UploadStatus["state"], string> = {
    initializing: "正在初始化", uploading: "等待续传", completing: "正在合并", verifying: "正在校验",
    ready: "视频已就绪", cancelled: "已取消", expired: "上传已过期", failed: "视频校验失败"
  };

  return <div>
    <label htmlFor="post-video">知文视频</label>
    <input id="post-video" type="file" accept="video/mp4,.mp4" disabled={disabled || busy || status?.state === "ready"}
      onChange={(event) => {
        const selected = event.target.files?.[0];
        event.target.value = "";
        if (selected) void start(selected);
      }} />
    {status && <progress aria-label="视频上传进度" max={status.size_bytes} value={bytes} style={{ width: "100%" }} />}
    <div role="status">{busy && !status ? "正在计算分片校验值" : busy && status?.state === "uploading" ? "正在上传" : status ? labels[status.state] : ""}</div>
    {(error || status?.error) && <p role="alert">{error || status?.error}</p>}
    {busy && upload.current && <Button type="button" variant="secondary" icon={<Pause size={16} />} onClick={() => upload.current?.abort()}>暂停</Button>}
    {!busy && file && status?.state !== "ready" && <Button type="button" variant="secondary" icon={<Play size={16} />} disabled={disabled} onClick={() => void start(file)}>继续上传</Button>}
    {!busy && status && <Button type="button" variant="secondary" icon={<Trash2 size={16} />} disabled={disabled} onClick={() => void remove()}>移除视频</Button>}
    {!busy && status && <Button type="button" variant="secondary" disabled={disabled} onClick={shareDraft}>在地址栏显示草稿链接</Button>}
  </div>;
}
