import { useCallback, useEffect, useRef, useState } from "react";
import { contentService } from "@/services/contentService";
import type { Article } from "@/types/domain";

type FeedState = {
  items: Article[];
  nextCursor?: string;
  loading: boolean;
  error: boolean;
};

export const useArticleFeed = (kind: "public" | "mine", scope: string | null) => {
  const [state, setState] = useState<FeedState>({ items: [], loading: true, error: false });
  const pending = useRef<AbortController | null>(null);

  const load = useCallback(async (cursor?: string) => {
    if (scope === null || pending.current) return;
    const request = new AbortController();
    pending.current = request;
    setState((previous) => ({ ...previous, loading: true, error: false }));
    try {
      const page = await contentService.feed(kind, cursor, request.signal);
      if (request.signal.aborted) return;
      setState((previous) => {
        if (!cursor) return { ...page, loading: false, error: false };
        const ids = new Set(previous.items.map((article) => article.id));
        return {
          items: [...previous.items, ...page.items.filter((article) => !ids.has(article.id))],
          nextCursor: page.nextCursor,
          loading: false,
          error: false
        };
      });
    } catch {
      if (!request.signal.aborted) {
        setState((previous) => ({ ...previous, loading: false, error: true }));
      }
    } finally {
      if (pending.current === request) pending.current = null;
    }
  }, [kind, scope]);

  useEffect(() => {
    setState({ items: [], loading: scope !== null, error: false });
    void load();
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, [load, scope]);

  return { ...state, loadMore: () => void load(state.nextCursor) };
};
