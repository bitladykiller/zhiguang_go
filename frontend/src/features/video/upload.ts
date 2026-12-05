import { ApiError, requestJson } from "@/services/apiClient";

const partSize = 8 * 1024 * 1024;
const maxSize = 512 * 1024 * 1024;

export type UploadStatus = {
  session_id: string;
  manifest_id: string;
  state: "initializing" | "uploading" | "completing" | "verifying" | "ready" | "cancelled" | "expired" | "failed";
  size_bytes: number;
  part_size_bytes: number;
  confirmed_parts: number[];
  missing_parts: number[];
  error?: string;
};

type PartURL = { number: number; url: string; sha256: string };
type Progress = (status: UploadStatus, uploadedBytes: number) => void;
const base = (post: string) => `/api/v1/knowposts/${encodeURIComponent(post)}/video-uploads`;

export const activeVideo = async (post: string, signal?: AbortSignal) => {
  try {
    return await requestJson<UploadStatus>(base(post), { signal });
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) return undefined;
    throw error;
  }
};

export const cancelVideo = (post: string, session: string) =>
  requestJson(`${base(post)}/${encodeURIComponent(session)}`, { method: "DELETE" });

function manifest(file: File, signal: AbortSignal): Promise<string[]> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const worker = new Worker(new URL("./manifest.worker.ts", import.meta.url), { type: "module" });
    const close = () => {
      worker.terminate();
      signal.removeEventListener("abort", abort);
    };
    const abort = () => {
      close();
      reject(signal.reason);
    };
    signal.addEventListener("abort", abort, { once: true });
    worker.onmessage = (event: MessageEvent<{ checksums?: string[]; error?: string }>) => {
      close();
      if (event.data.checksums) resolve(event.data.checksums);
      else reject(new Error(event.data.error));
    };
    worker.onerror = () => {
      close();
      reject(new Error("无法读取视频文件"));
    };
    worker.postMessage({ file, partSize });
  });
}

function wait(ms: number, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const abort = () => {
      window.clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = window.setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    signal.addEventListener("abort", abort, { once: true });
  });
}

class PartError extends Error {
  constructor(readonly status: number, readonly storageCode: string, readonly retryAfter: number) {
    super(storageCode || "视频分片传输失败");
  }
}

function sendPart(part: PartURL, file: File, size: number, signal: AbortSignal, progress: (bytes: number) => void): Promise<void> {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const req = new XMLHttpRequest();
    const abort = () => req.abort();
    signal.addEventListener("abort", abort, { once: true });
    req.onloadend = () => signal.removeEventListener("abort", abort);
    req.open("PUT", part.url);
    req.timeout = 120_000;
    req.setRequestHeader("x-amz-checksum-sha256", part.sha256);
    req.upload.onprogress = (event) => progress(event.loaded);
    req.onabort = () => reject(signal.reason);
    req.onerror = req.ontimeout = () => reject(new PartError(0, "", 0));
    req.onload = () => {
      if (req.status >= 200 && req.status < 300) {
        resolve();
        return;
      }
      const xml = new DOMParser().parseFromString(req.responseText, "application/xml");
      const header = req.getResponseHeader("Retry-After");
      const retryAfter = header ? (Number.isFinite(Number(header)) ? Number(header) * 1000 : Date.parse(header) - Date.now()) : 0;
      reject(new PartError(req.status, xml.querySelector("Code")?.textContent ?? "", Math.max(0, retryAfter || 0)));
    };
    const start = (part.number - 1) * size;
    req.send(file.slice(start, start + size));
  });
}

async function reconcile(path: string, signal: AbortSignal) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await requestJson<UploadStatus>(path, { signal });
    } catch (error) {
      signal.throwIfAborted();
      if (attempt === 3 || (error instanceof ApiError && error.status && error.status < 500 && error.status !== 429)) throw error;
      await wait((2 ** attempt + Math.random()) * 1000, signal);
    }
  }
}

export async function uploadVideo(post: string, file: File, signal: AbortSignal, progress: Progress) {
  if (file.size < 1 || file.size > maxSize) throw new Error("视频大小须在 512 MiB 以内。");
  const checksums = await manifest(file, signal);
  let session = await requestJson<UploadStatus>(base(post), {
    method: "POST", signal, body: JSON.stringify({ size_bytes: file.size, checksums })
  });
  const path = `${base(post)}/${session.session_id}`;
  const attempts = new Map<number, number>();
  const renewed = new Set<number>();
  const blocked = new Map<number, string>();
  let concurrency = 4;

  const confirmedBytes = () => session.confirmed_parts.reduce(
    (total, number) => total + Math.min(session.part_size_bytes, file.size - (number - 1) * session.part_size_bytes), 0
  );

  for (;;) {
    signal.throwIfAborted();
    progress(session, session.state === "ready" ? file.size : confirmedBytes());
    switch (session.state) {
      case "ready":
        return;
      case "initializing":
      case "completing":
      case "verifying":
        await wait(1000, signal);
        session = await reconcile(path, signal);
        continue;
      case "uploading":
        break;
      default:
        throw new Error(session.error || "上传会话已结束，请重新选择视频。");
    }

    session = await reconcile(path, signal);
    if (session.state !== "uploading") continue;
    if (session.missing_parts.length === 0) {
      try {
        session = await requestJson<UploadStatus>(`${path}/complete`, { method: "POST", signal });
      } catch (error) {
        signal.throwIfAborted();
        if (error instanceof ApiError && error.status && error.status < 500 && error.status !== 409) throw error;
        session = await reconcile(path, signal);
        if (session.state === "uploading") throw error;
      }
      continue;
    }
    const numbers = session.missing_parts
      .filter((number) => !blocked.has(number) && (attempts.get(number) ?? 0) < 4)
      .sort((a, b) => (attempts.get(a) ?? 0) - (attempts.get(b) ?? 0))
      .slice(0, concurrency);
    if (numbers.length === 0) {
      const reason = session.missing_parts.map((number) => blocked.get(number)).find(Boolean);
      throw new Error(reason ?? "部分分片未能上传。已保留进度，可以重试缺失分片。");
    }
    let urls: PartURL[];
    try {
      urls = await requestJson<PartURL[]>(`${path}/part-urls`, {
        method: "POST", signal, body: JSON.stringify({ manifest_id: session.manifest_id, parts: numbers })
      });
    } catch (error) {
      if (!(error instanceof ApiError) || error.status !== 409) throw error;
      session = await reconcile(path, signal);
      if (session.state === "uploading") throw error;
      continue;
    }

    const inflight = new Map<number, number>();
    const baseBytes = confirmedBytes();
    const errors = await Promise.all(urls.map(async (part) => {
      attempts.set(part.number, (attempts.get(part.number) ?? 0) + 1);
      try {
        await sendPart(part, file, session.part_size_bytes, signal, (bytes) => {
          inflight.set(part.number, bytes);
          progress(session, baseBytes + [...inflight.values()].reduce((total, value) => total + value, 0));
        });
        return undefined;
      } catch (error) {
        inflight.delete(part.number);
        return { number: part.number, error };
      }
    }));
    signal.throwIfAborted();
    session = await reconcile(path, signal);
    if (session.state !== "uploading") continue;

    let backoff = 0;
    for (const failure of errors) {
      if (!failure || !session.missing_parts.includes(failure.number)) continue;
      const { number, error } = failure;
      if (!(error instanceof PartError)) throw error;
      if (error.storageCode === "NoSuchUpload") throw new Error("存储上传会话已失效，请取消后重新上传。");
      if (error.status === 403 && !renewed.has(number)) {
        renewed.add(number);
        continue;
      }
      if (error.status !== 0 && error.status !== 429 && error.status < 500) {
        blocked.set(number, error.status === 403 ? "部分分片上传授权失败，请重试。" : "分片校验失败，请重新选择原视频。");
        continue;
      }
      if (error.status === 429 || error.status === 503) concurrency = Math.max(1, Math.floor(concurrency / 2));
      backoff = Math.max(backoff, error.retryAfter, Math.min(30, 2 ** ((attempts.get(number) ?? 1) - 1) + Math.random()) * 1000);
    }
    if (backoff > 0) await wait(backoff, signal);
  }
}
