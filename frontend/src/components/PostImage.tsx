import { useEffect, useState } from "react";
import type { ImgHTMLAttributes } from "react";
import { requestImage } from "@/services/apiClient";

const fallback = "/covers/design-lab.png";

type PostImageProps = Omit<ImgHTMLAttributes<HTMLImageElement>, "src"> & {
  src: string;
  authenticated?: boolean;
};

export const PostImage = ({ src, authenticated, alt = "", ...props }: PostImageProps) => {
  const needsToken = authenticated && src.startsWith("/api/v1/knowposts/");
  const [loaded, setLoaded] = useState<{ src: string; url: string }>();

  useEffect(() => {
    if (!needsToken) return;
    const controller = new AbortController();
    let url: string | undefined;
    void requestImage(src, controller.signal).then((blob) => {
      if (controller.signal.aborted) return;
      url = URL.createObjectURL(blob);
      setLoaded({ src, url });
    }).catch(() => {
      if (!controller.signal.aborted) setLoaded({ src, url: fallback });
    });
    return () => {
      controller.abort();
      if (url) URL.revokeObjectURL(url);
    };
  }, [needsToken, src]);

  const imageURL = needsToken ? (loaded?.src === src ? loaded.url : undefined) : src;
  return <img {...props} src={imageURL} alt={alt} onError={(event) => {
    if (event.currentTarget.getAttribute("src") !== fallback) event.currentTarget.src = fallback;
  }} />;
};
