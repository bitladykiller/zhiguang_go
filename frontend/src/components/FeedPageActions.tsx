import { ChevronDown, RefreshCw } from "lucide-react";
import Button from "@/components/ui/Button";
import styles from "@/pages/PageStyles.module.css";

type FeedPageActionsProps = {
  nextCursor?: string;
  loading: boolean;
  error: boolean;
  loadMore: () => void;
};

const FeedPageActions = ({ nextCursor, loading, error, loadMore }: FeedPageActionsProps) => {
  if (!nextCursor && !error) return null;

  return (
    <div className={styles.feedActions}>
      {error ? <span role="status">知文加载失败</span> : null}
      <Button
        type="button"
        variant="secondary"
        icon={error ? <RefreshCw size={16} /> : <ChevronDown size={16} />}
        disabled={loading}
        onClick={loadMore}
      >
        {loading ? "加载中…" : error ? "重试" : "加载更多"}
      </Button>
    </div>
  );
};

export default FeedPageActions;
