import { ImagePlus, Star, Trash2 } from "lucide-react";
import { useEffect, useState } from "react";
import Button from "@/components/ui/Button";
import { PostImage } from "@/components/PostImage";
import styles from "@/components/PostImagePicker.module.css";

export type PostImageSelection = string | File;
const supported = ["image/jpeg", "image/png", "image/webp", "image/gif"];

const ImagePreview = ({ image }: { image: PostImageSelection }) => {
  const [url, setURL] = useState("");
  useEffect(() => {
    if (typeof image === "string") return;
    const preview = URL.createObjectURL(image);
    setURL(preview);
    return () => URL.revokeObjectURL(preview);
  }, [image]);
  return <PostImage authenticated src={typeof image === "string" ? image : url} alt="图片预览" />;
};

export const PostImagePicker = ({ images, onChange, disabled }: {
  images: PostImageSelection[];
  onChange: (images: PostImageSelection[]) => void;
  disabled?: boolean;
}) => {
  const [error, setError] = useState("");
  return (
    <div className={styles.picker}>
      <label className={styles.add}>
        <ImagePlus size={17} aria-hidden="true" /> 选择图片
        <input aria-label="选择图片" type="file" multiple accept={supported.join(",")} disabled={disabled}
          onChange={(event) => {
            const files = Array.from(event.target.files ?? []);
            event.target.value = "";
            if (!files.length) return;
            if (images.length + files.length > 9) {
              setError("最多选择 9 张图片。");
              return;
            }
            if (files.some((file) => !supported.includes(file.type) || file.size === 0 || file.size > 8 * 1024 * 1024)) {
              setError("请选择 8 MiB 以内的 JPG、PNG、WebP 或 GIF 图片。");
              return;
            }
            setError("");
            onChange([...images, ...files]);
          }} />
      </label>
      {error && <span className={styles.error} role="alert">{error}</span>}
      {images.length > 0 && <ul className={styles.grid}>
        {images.map((image, index) => (
          <li key={index} className={styles.preview}>
            <ImagePreview image={image} />
            <div className={styles.controls}>
              {index === 0 ? <span>封面</span> : (
                <Button type="button" variant="ghost" icon={<Star size={15} />} title="设为封面" aria-label={`将第 ${index + 1} 张设为封面`}
                  disabled={disabled} onClick={() => onChange([image, ...images.filter((_, i) => i !== index)])} />
              )}
              <Button type="button" variant="ghost" icon={<Trash2 size={15} />} title="移除图片" aria-label={`移除第 ${index + 1} 张图片`}
                disabled={disabled} onClick={() => {
                  setError("");
                  onChange(images.filter((_, i) => i !== index));
                }} />
            </div>
          </li>
        ))}
      </ul>}
    </div>
  );
};
