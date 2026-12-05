import clsx from "clsx";
import { ArrowLeft, Bookmark, Calendar, Clock, Eye, Heart } from "lucide-react";
import { useEffect, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import Button from "@/components/ui/Button";
import { PostImage } from "@/components/PostImage";
import { PostImagePicker, type PostImageSelection } from "@/components/PostImagePicker";
import Ornament from "@/components/decor/Ornament";
import { EngagementButton } from "@/features/engagement/EngagementButton";
import SealMark from "@/components/decor/SealMark";
import EmptyState from "@/components/ui/EmptyState";
import Tag from "@/components/ui/Tag";
import AppLayout from "@/layouts/AppLayout";
import { contentService } from "@/services/contentService";
import type { Article } from "@/types/domain";
import styles from "@/pages/PageStyles.module.css";
import detail from "@/pages/PostDetailPage.module.css";
import PostVideo from "@/features/video/PostVideo";
import Discussion from "@/features/discussion/Discussion";
import { useAuth } from "@/features/auth/AuthProvider";

const PostDetailPage = () => {
  const { id } = useParams<{ id: string }>();
  const { user } = useAuth();
  const viewer = user?.id;
  const [article, setArticle] = useState<Article | null>(null);
  const [loading, setLoading] = useState(true);
  const [params, setParams] = useSearchParams();
  const [images, setImages] = useState<PostImageSelection[]>();
  const [savingImages, setSavingImages] = useState(false);
  const [imageError, setImageError] = useState("");
  const editing = article?.canEditImages && params.get("edit-images") === "1";

  useEffect(() => {
    let cancelled = false;
    if (!id) return;
    setLoading(true);
    setImages(undefined);
    setImageError("");
    void contentService.detail(id).then((item) => {
      if (!cancelled) {
        setArticle(item);
        setLoading(false);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [id, viewer]);

  const saveImages = async (post: Article) => {
    if (!images || savingImages) return;
    setSavingImages(true);
    setImageError("");
    try {
      const urls = await contentService.uploadImages(post.id, images);
      await contentService.saveImages(post.id, urls);
      setArticle({ ...post, images: urls, cover: urls[0] ?? "/covers/design-lab.png" });
      setImages(undefined);
      setParams({}, { replace: true });
    } catch (err) {
      setImageError(err instanceof Error ? err.message : "图片保存失败，请重试。");
    } finally {
      setSavingImages(false);
    }
  };

  return (
    <AppLayout>
      <div className={styles.page}>
        {loading ? (
          <EmptyState busy title="正在展卷" description="正在读取正文与作者信息。" />
        ) : !article ? (
          <EmptyState title="知文不存在" description="这篇内容可能已删除或暂未公开。" />
        ) : (
          <>
            <Link to="/" className={clsx(detail.backLink, "rise", "d1")}>
              <ArrowLeft size={14} />
              返回星图
            </Link>

            <section className={clsx(detail.heroMedia, "bloom", "d1")}>
              <PostImage src={article.cover} authenticated={article.privateImages} />
              <SealMark size="md" className={detail.heroSeal} />
              <div className={detail.heroText}>
                <div className={detail.heroTags}>
                  <Tag tone="gold">{article.level}</Tag>
                  {article.tags.map((tag) => (
                    <Tag key={tag}>{tag}</Tag>
                  ))}
                </div>
                <h1>{article.title}</h1>
                <div className={detail.heroMeta}>
                  {article.publishedAt ? (
                    <span>
                      <Calendar size={13} style={{ verticalAlign: -2, marginRight: 6 }} />
                      {article.publishedAt}
                    </span>
                  ) : null}
                  <span>
                    <Clock size={13} style={{ verticalAlign: -2, marginRight: 6 }} />
                    约 {article.minutes} 分钟
                  </span>
                  <span>
                    <Eye size={13} style={{ verticalAlign: -2, marginRight: 6 }} />
                    {article.reads.toLocaleString()} 次夜读
                  </span>
                </div>
              </div>
            </section>

            {article.canEditImages && (
              editing ? (
                <section className={detail.imageEditor} aria-label="编辑知文图片">
                  <PostImagePicker images={images ?? article.images ?? []} onChange={setImages} disabled={savingImages} />
                  {imageError && <p className={styles.error} role="alert">{imageError}</p>}
                  <div className={styles.headerActions}>
                    <Button type="button" onClick={() => void saveImages(article)} disabled={!images || savingImages}>
                      {savingImages ? "保存中" : "保存图片"}
                    </Button>
                    <Button type="button" variant="secondary" disabled={savingImages} onClick={() => {
                      setImages(undefined);
                      setImageError("");
                      setParams({}, { replace: true });
                    }}>取消</Button>
                  </div>
                </section>
              ) : <div><Button type="button" variant="secondary" onClick={() => setParams({ "edit-images": "1" })}>编辑图片</Button></div>
            )}

            <div className={detail.bodyGrid}>
              <article className={clsx(detail.article, "rise", "d3")}>
                {article.summary ? <blockquote className={detail.lead}>{article.summary}</blockquote> : null}
                <Ornament label="正 文" />
                <p className={detail.prose}>{article.content}</p>
                <PostVideo key={article.id} post={article.id} />
                {(article.images?.length ?? 0) > 1 && <div className={detail.gallery}>
                  {article.images?.slice(1).map((src, index) => (
                    <PostImage key={index} src={src} authenticated={article.privateImages} alt={`正文配图 ${index + 1}`} loading="lazy" />
                  ))}
                </div>}
                {article.legacyContentURL && <a href={article.legacyContentURL} target="_blank" rel="noreferrer">打开原正文</a>}
                <div className={detail.signature}>
                  <em>—— {article.author.name} · 谨识</em>
                  <SealMark size="sm" />
                </div>
                <Ornament />
                <Discussion key={article.id + ":" + (viewer ?? "") + ":" + (params.get("comment") ?? "")} post={article.id}
                  focus={params.get("comment") ?? undefined} />
              </article>

              <aside className={clsx(detail.rail, "rise", "d4")}>
                <div className={detail.authorCard}>
                  <div className={detail.authorRow}>
                    <span className={detail.authorAvatar}>{article.author.name.slice(0, 1)}</span>
                    <div>
                      <strong>{article.author.name}</strong>
                      <small>{article.author.title}</small>
                    </div>
                  </div>
                  {article.author.skills.length > 0 ? (
                    <div className={styles.headerActions}>
                      {article.author.skills.map((skill) => (
                        <Tag key={skill} tone="gold">
                          {skill}
                        </Tag>
                      ))}
                    </div>
                  ) : null}
                </div>

                <div className={styles.insightList}>
                  <div className={styles.insight}>
                    <span>
                      <Clock size={17} />
                    </span>
                    <div>
                      <strong>{article.minutes} 分钟</strong>
                      <p>建议阅读时间</p>
                    </div>
                  </div>
                  <div className={styles.insight}>
                    <span>
                      <Eye size={17} />
                    </span>
                    <div>
                      <strong>{article.reads.toLocaleString()}</strong>
                      <p>累计阅读</p>
                    </div>
                  </div>
                </div>

                <div className={detail.railActions}>
                  <EngagementButton key={`${article.id}:fav`} entityID={article.id} metric="fav"
                    initial={article.faved === true} count={article.favorites} icon={<Bookmark size={17} />} />
                  <EngagementButton key={`${article.id}:like`} entityID={article.id} metric="like"
                    initial={article.liked === true} count={article.likes} icon={<Heart size={17} />} />
                </div>
              </aside>
            </div>
          </>
        )}
      </div>
    </AppLayout>
  );
};

export default PostDetailPage;
