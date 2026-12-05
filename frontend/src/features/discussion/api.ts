import { requestJson } from "@/services/apiClient";

export type Comment = {
  id: string;
  author_name: string;
  root_id: string;
  reply_to_name?: string;
  body: string;
  created_at: string;
};

export type Notice = {
  comment_id: string;
  post_id: string;
  post_title: string;
  author_name: string;
  is_reply: boolean;
  created_at: string;
  read: boolean;
};

type Page<T> = { items: T[]; next_cursor?: string };
const comments = (post: string) => `/api/v1/knowposts/${encodeURIComponent(post)}/comments`;
const inbox = "/api/v1/notifications/comments";
const query = (params: Record<string, string | undefined>) => {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) if (value) search.set(key, value);
  return search.size ? `?${search}` : "";
};

export const discussion = {
  list: (post: string, root?: string, cursor?: string, signal?: AbortSignal) =>
    requestJson<Page<Comment>>(comments(post) + query({ root_id: root, cursor }), { signal }),
  get: (post: string, id: string, signal?: AbortSignal) =>
    requestJson<Comment>(`${comments(post)}/${encodeURIComponent(id)}`, { signal }),
  create: (post: string, body: string, requestID: string, reply?: string, signal?: AbortSignal) =>
    requestJson<{ id: string }>(comments(post), {
      method: "POST", body: JSON.stringify({ body, request_id: requestID, reply_to_id: reply }), signal
    }),
  inbox: (cursor?: string, signal?: AbortSignal) => requestJson<Page<Notice>>(inbox + query({ cursor }), { signal }),
  markRead: (id: string) => requestJson<void>(`${inbox}/${encodeURIComponent(id)}/read`, { method: "PUT" })
};

export const commentTime = (date: string) => new Date(date).toLocaleString("zh-CN", {
  year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit"
});
