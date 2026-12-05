import { MessageCircle, Send, X } from "lucide-react";
import { useEffect, useRef, useState, type FormEvent } from "react";
import { Link } from "react-router-dom";
import Button from "@/components/ui/Button";
import { useAuth } from "@/features/auth/AuthProvider";
import { ApiError } from "@/services/apiClient";
import { requestId } from "@/services/requestId";
import { commentTime, discussion, type Comment } from "./api";
import styles from "./Discussion.module.css";

type Thread = { items: Comment[]; cursor?: string };
type Target = { root: Comment; reply?: Comment };
const empty: Thread = { items: [] };

export default function Discussion({ post, focus }: { post: string; focus?: string }) {
  const { user } = useAuth();
  const [roots, setRoots] = useState<Thread>(empty);
  const [threads, setThreads] = useState<Record<string, Thread>>({});
  const [target, setTarget] = useState<Target>();
  const [reply, setReply] = useState<Comment>();
  const [body, setBody] = useState("");
  const [error, setError] = useState("");
  const [focusError, setFocusError] = useState("");
  const [unavailable, setUnavailable] = useState(false);
  const [loading, setLoading] = useState(true);
  const [sending, setSending] = useState(false);
  const [pending, setPending] = useState<string>();
  const [refresh, setRefresh] = useState(0);
  const requestID = useRef("");
  const requestBody = useRef("");
  const field = useRef<HTMLTextAreaElement>(null);
  const spot = useRef<HTMLElement>(null);
  const lifetime = useRef<AbortController>();

  useEffect(() => {
    const controller = new AbortController();
    lifetime.current = controller;
    setLoading(true);
    setPending(undefined);
    setError("");
    setUnavailable(false);
    void discussion.list(post, undefined, undefined, controller.signal).then((page) => {
      if (!controller.signal.aborted) setRoots({ items: page.items, cursor: page.next_cursor });
    }).catch((failure: Error) => {
      if (controller.signal.aborted) return;
      if (failure instanceof ApiError && failure.status === 404) setUnavailable(true);
      else setError(failure.message);
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [post, refresh]);

  useEffect(() => {
    if (!focus) return;
    const controller = new AbortController();
    setTarget(undefined);
    setFocusError("");
    void (async () => {
      try {
        const item = await discussion.get(post, focus, controller.signal);
        const root = item.root_id === "0" ? item : await discussion.get(post, item.root_id, controller.signal);
        if (!controller.signal.aborted) setTarget(item.id === root.id ? { root } : { root, reply: item });
      } catch {
        if (!controller.signal.aborted) setFocusError("该评论暂时无法查看。");
      }
    })();
    return () => controller.abort();
  }, [post, focus]);

  useEffect(() => {
    if (target && !loading) spot.current?.scrollIntoView({ block: "center" });
  }, [target, loading]);

  const append = async (root?: string) => {
    if (pending || sending) return;
    const current = root ? threads[root] : roots;
    const signal = lifetime.current?.signal;
    setPending(root ?? "roots");
    setError("");
    try {
      const page = await discussion.list(post, root, current?.cursor, signal);
      if (signal?.aborted) return;
      const next = { items: [...(current?.items ?? []), ...page.items], cursor: page.next_cursor };
      if (root) setThreads((previous) => ({ ...previous, [root]: next }));
      else setRoots(next);
    } catch (failure) {
      if (!signal?.aborted) setError(failure instanceof Error ? failure.message : "评论加载失败");
    } finally {
      if (!signal?.aborted) setPending(undefined);
    }
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    const text = body.trim();
    if (!text || !user || sending || pending) return;
    const payload = JSON.stringify([text, reply?.id]);
    if (requestBody.current !== payload) {
      requestID.current = requestId();
      requestBody.current = payload;
    }
    setSending(true);
    setError("");
    const signal = lifetime.current?.signal;
    try {
      const { id } = await discussion.create(post, text, requestID.current, reply?.id, signal);
      const item = await discussion.get(post, id, signal);
      if (signal?.aborted) return;
      if (item.root_id === "0") {
        setRoots((previous) => ({ ...previous, items: [item, ...previous.items.filter((row) => row.id !== id)] }));
      } else {
        const first = await discussion.list(post, item.root_id, undefined, signal);
        if (signal?.aborted) return;
        setThreads((previous) => ({ ...previous, [item.root_id]: { items: first.items, cursor: first.next_cursor } }));
      }
      setReply(undefined);
      setBody("");
      requestID.current = "";
      requestBody.current = "";
    } catch (failure) {
      if (!signal?.aborted) setError(failure instanceof Error ? failure.message : "评论发送失败");
    } finally {
      if (!signal?.aborted) setSending(false);
    }
  };

  const row = (item: Comment) => (
    <div className={styles.comment} id={`comment-${item.id}`}>
      <header><strong>{item.author_name}</strong><time dateTime={item.created_at}>{commentTime(item.created_at)}</time></header>
      <p>{item.reply_to_name && <strong>回复 {item.reply_to_name} · </strong>}{item.body}</p>
      {user && <Button type="button" variant="ghost" disabled={sending} onClick={() => {
        setReply(item);
        field.current?.focus();
      }}>回复</Button>}
    </div>
  );

  if (unavailable && !focus) return null;
  const rootItems = target ? [target.root, ...roots.items.filter((item) => item.id !== target.root.id)] : roots.items;
  return (
    <section className={styles.discussion} aria-labelledby="discussion-title">
      <h2 id="discussion-title"><MessageCircle size={19} /> 讨论</h2>
      {!unavailable && (user ? (
        <form className={styles.composer} onSubmit={submit}>
          {reply && <div className={styles.controls}>
            <span>回复 {reply.author_name}</span>
            <Button type="button" variant="ghost" icon={<X size={15} />} disabled={sending} onClick={() => setReply(undefined)}>取消回复</Button>
          </div>}
          <textarea ref={field} aria-label="评论内容" rows={3} placeholder="写下你的问题或补充" value={body}
            disabled={sending} onChange={(event) => {
              if (Array.from(event.target.value).length <= 2000) setBody(event.target.value);
            }} />
          <Button type="submit" icon={<Send size={16} />} disabled={!body.trim() || sending || loading || !!pending}>
            {sending ? "发送中" : "发送"}
          </Button>
        </form>
      ) : <Link to="/login">登录后参与讨论</Link>)}
      {loading && <p role="status">正在载入评论</p>}
      {focusError && <p role="status">{focusError}</p>}
      {error && <div role="alert">{error} {!rootItems.length && <Button type="button" variant="ghost" onClick={() => setRefresh((n) => n + 1)}>重试</Button>}</div>}
      {!loading && !unavailable && !error && !rootItems.length && <p>还没有评论。</p>}
      {rootItems.map((root) => {
        const replies = threads[root.id];
        const focused = target?.root.id === root.id ? target : undefined;
        const items = focused?.reply
          ? [focused.reply, ...(replies?.items ?? []).filter((item) => item.id !== focused.reply?.id)]
          : replies?.items ?? [];
        return <article key={root.id} ref={focused && !focused.reply ? spot : undefined} className={styles.thread} data-highlight={!!focused && !focused.reply}>
          {row(root)}
          {items.length > 0 && <div className={styles.replies}>{items.map((item) => (
            <section key={item.id} ref={focused?.reply?.id === item.id ? spot : undefined} data-highlight={focused?.reply?.id === item.id}>
              {row(item)}
            </section>
          ))}</div>}
          {(!replies || replies.cursor) && <Button type="button" variant="ghost" disabled={!!pending || sending} onClick={() => void append(root.id)}>
            {pending === root.id ? "载入中" : replies ? "更多回复" : "查看回复"}
          </Button>}
          {replies && !items.length && <p className={styles.muted}>还没有回复。</p>}
        </article>;
      })}
      {roots.cursor && <Button type="button" variant="secondary" disabled={!!pending || sending} onClick={() => void append()}>
        {pending === "roots" ? "载入中" : "更多评论"}
      </Button>}
    </section>
  );
}
