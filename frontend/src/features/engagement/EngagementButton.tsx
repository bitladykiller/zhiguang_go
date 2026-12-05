import { useEffect, useRef, useState, type ReactNode } from "react";
import { useNavigate } from "react-router-dom";
import Button from "@/components/ui/Button";
import { useAuth } from "@/features/auth/AuthProvider";
import { ApiError, requestJson } from "@/services/apiClient";
import { requestId as operationID } from "@/services/requestId";

type Intent = { id: string; active: boolean };

type Props = {
  entityID: string;
  metric: "like" | "fav";
  initial: boolean;
  count: number;
  icon: ReactNode;
};

export function EngagementButton(props: Props) {
  const { user } = useAuth();
  const navigate = useNavigate();
  const { entityID } = props;
  return <EngagementControl key={user?.id ?? "guest"} {...props}
    authorize={() => {
      if (user) return true;
      navigate("/login");
      return false;
    }} storageKey={user ? `zg:engagement:${user.id}:${entityID}:${props.metric}` : undefined} />;
}

function readIntent(key: string | undefined): Intent | null {
  if (!key) return null;
  try {
    const value = JSON.parse(sessionStorage.getItem(key) ?? "null");
    return typeof value?.id === "string" && typeof value.active === "boolean" ? value : null;
  } catch {
    return null;
  }
}

function saveIntent(key: string | undefined, intent: Intent | null) {
  if (!key) return;
  try {
    if (intent) sessionStorage.setItem(key, JSON.stringify(intent));
    else sessionStorage.removeItem(key);
  } catch {
    // The in-memory request can still be confirmed.
  }
}

function EngagementControl({ entityID, metric, initial, count, icon, authorize, storageKey }: Props & {
  authorize: () => boolean;
  storageKey?: string;
}) {
  const [active, setActive] = useState(() => readIntent(storageKey)?.active ?? initial);
  const [status, setStatus] = useState<"idle" | "pending" | "retry" | "failed">(
    () => readIntent(storageKey) ? "retry" : "idle"
  );
  const accepted = useRef(initial);
  const desired = useRef(active);
  const pending = useRef<Intent | null>(readIntent(storageKey));
  const running = useRef(false);
  const lifetime = useRef<AbortController | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    lifetime.current = controller;
    return () => controller.abort();
  }, []);

  async function submit() {
    if (running.current || !lifetime.current) return;
    running.current = true;
    const lifetimeSignal = lifetime.current.signal;
    let uncertain = status === "retry";
    try {
      while (pending.current || desired.current !== accepted.current) {
        const intent = pending.current ?? { id: operationID(), active: desired.current };
        pending.current = intent;
        saveIntent(storageKey, intent);
        setStatus("pending");
        let delivered = false;
        for (let attempt = 0; attempt < 2; attempt++) {
          try {
            const action = intent.active ? metric : `un${metric}`;
            await requestJson(`/api/v1/counter/${action}`, {
              method: "POST",
              body: JSON.stringify({ entity_type: "knowpost", entity_id: entityID, operation_id: intent.id }),
              signal: AbortSignal.any([lifetimeSignal, AbortSignal.timeout(1500)])
            });
            delivered = true;
            break;
          } catch (error) {
            if (lifetimeSignal.aborted) return;
            if (error instanceof ApiError && error.status && error.status < 500) {
              if (!uncertain) {
                pending.current = null;
                saveIntent(storageKey, null);
                desired.current = accepted.current;
                setActive(accepted.current);
                setStatus("failed");
                return;
              }
              break;
            }
            uncertain = true;
          }
        }
        if (!delivered) {
          setStatus("retry");
          return;
        }
        uncertain = false;
        accepted.current = intent.active;
        pending.current = null;
        saveIntent(storageKey, null);
      }
      setStatus("idle");
    } finally {
      running.current = false;
    }
  }

  function toggle() {
    if (!authorize()) return;
    desired.current = !desired.current;
    setActive(desired.current);
    void submit();
  }

  const like = metric === "like";
  const label = like ? (active ? "已点亮" : "点亮此文") : (active ? "已收藏" : "收藏");
  if (!/^\d+$/.test(entityID)) return <Button icon={icon} disabled>{label} · {count.toLocaleString()}</Button>;
  return <>
    <Button variant={like ? (active ? "danger" : "ghost") : (active ? "primary" : "secondary")}
      icon={icon} onClick={toggle} aria-pressed={active}>
      {label} · {Math.max(0, count + Number(active) - Number(initial)).toLocaleString()}
    </Button>
    {status === "pending" && <small role="status">确认中</small>}
    {status === "retry" && <Button variant="ghost" onClick={() => void submit()}>重新确认</Button>}
    {status === "failed" && <small role="status">提交失败，请重试</small>}
  </>;
}
