import { useEffect, useRef, useState } from "react";
import { Check } from "lucide-react";
import { Link, Navigate, useNavigate } from "react-router-dom";
import Button from "@/components/ui/Button";
import { useAuth } from "@/features/auth/AuthProvider";
import { commentTime, discussion, type Notice } from "@/features/discussion/api";
import discussionStyles from "@/features/discussion/Discussion.module.css";
import AppLayout from "@/layouts/AppLayout";
import styles from "./PageStyles.module.css";

export default function NotificationsPage() {
  const { user } = useAuth();
  return user ? <Inbox key={user.id} /> : <Navigate to="/login" replace />;
}

function Inbox() {
  const [items, setItems] = useState<Notice[]>([]);
  const [cursor, setCursor] = useState<string>();
  const [busy, setBusy] = useState(true);
  const [marking, setMarking] = useState<string>();
  const [error, setError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const lifetime = useRef<AbortController>();
  const navigate = useNavigate();

  useEffect(() => {
    const controller = new AbortController();
    lifetime.current = controller;
    setBusy(true);
    setError("");
    void discussion.inbox(undefined, controller.signal).then((page) => {
      if (!controller.signal.aborted) {
        setItems(page.items);
        setCursor(page.next_cursor);
      }
    }).catch((failure: Error) => {
      if (!controller.signal.aborted) setError(failure.message);
    }).finally(() => {
      if (!controller.signal.aborted) setBusy(false);
    });
    return () => controller.abort();
  }, [refresh]);

  const loadMore = async () => {
    const signal = lifetime.current?.signal;
    setBusy(true);
    setError("");
    try {
      const page = await discussion.inbox(cursor, signal);
      if (signal?.aborted) return;
      setItems((current) => [...current, ...page.items]);
      setCursor(page.next_cursor);
    } catch (failure) {
      if (!signal?.aborted) setError(failure instanceof Error ? failure.message : "消息加载失败");
    } finally {
      if (!signal?.aborted) setBusy(false);
    }
  };

  const mark = async (item: Notice, href?: string) => {
    setMarking(item.comment_id);
    setError("");
    try {
      await discussion.markRead(item.comment_id);
      setItems((current) => current.map((notice) => notice.comment_id === item.comment_id ? { ...notice, read: true } : notice));
    } catch {
      setError("标记已读失败，请重试。");
    } finally {
      setMarking(undefined);
      if (href) navigate(href);
    }
  };

  return <AppLayout><div className={styles.page}>
    <h1>站内消息</h1>
    <Button type="button" variant="ghost" disabled={busy || !!marking} onClick={() => setRefresh((n) => n + 1)}>刷新</Button>
    {error && <p role="alert" className={styles.error}>{error}</p>}
    {busy && <p role="status">正在载入消息</p>}
    {!busy && !error && items.length === 0 && <p>暂无消息。</p>}
    {items.map((item) => {
      const href = `/post/${item.post_id}?comment=${item.comment_id}`;
      return <article key={item.comment_id} className={discussionStyles.notice}>
        <div>
          <Link to={href} onClick={(event) => {
            if (item.read || event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
            event.preventDefault();
            if (!marking) void mark(item, href);
          }}>
            <strong>{item.author_name}</strong> {item.is_reply ? "回复了你的评论" : "评论了你的知文"}《{item.post_title || "未命名知文"}》
          </Link>
          <time dateTime={item.created_at}>{item.read ? "已读" : "未读"} · {commentTime(item.created_at)}</time>
        </div>
        {!item.read && <Button type="button" variant="ghost" disabled={!!marking} icon={<Check size={16} />} onClick={() => void mark(item)}>标为已读</Button>}
      </article>;
    })}
    {cursor && <Button type="button" variant="secondary" disabled={busy} onClick={() => void loadMore()}>更多消息</Button>}
  </div></AppLayout>;
}
