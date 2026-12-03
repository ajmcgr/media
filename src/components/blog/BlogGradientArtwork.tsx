import type { CSSProperties } from "react";
import { cn } from "@/lib/utils";

type Props = {
  seed: string;
  label: string;
  className?: string;
};

const hashSeed = (value: string) => {
  let hash = 2166136261;
  for (let index = 0; index < value.length; index += 1) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 16777619);
  }
  return hash >>> 0;
};

/** A stable, pure-gradient treatment for every post, without image generation. */
export const blogGradientStyle = (seed: string): CSSProperties => {
  const hash = hashSeed(seed);
  const hue = hash % 360;
  const accent = (hue + 52 + ((hash >>> 8) % 78)) % 360;
  const deep = (hue + 205 + ((hash >>> 16) % 62)) % 360;
  const angle = 118 + (hash % 124);
  const firstX = 10 + ((hash >>> 5) % 76);
  const firstY = 8 + ((hash >>> 12) % 48);
  const secondX = 15 + ((hash >>> 18) % 70);
  const secondY = 50 + ((hash >>> 24) % 42);

  return {
    backgroundImage: [
      `radial-gradient(110% 95% at ${firstX}% ${firstY}%, hsl(${accent} 96% 73% / 0.95) 0%, transparent 57%)`,
      `radial-gradient(105% 120% at ${secondX}% ${secondY}%, hsl(${deep} 88% 58% / 0.72) 0%, transparent 61%)`,
      `linear-gradient(${angle}deg, hsl(${hue} 88% 48%) 0%, hsl(${accent} 90% 57%) 48%, hsl(${deep} 82% 42%) 100%)`,
    ].join(", "),
  };
};

const BlogGradientArtwork = ({ seed, label, className }: Props) => (
  <div
    role="img"
    aria-label={label}
    className={cn("h-full w-full", className)}
    style={blogGradientStyle(seed)}
  />
);

export default BlogGradientArtwork;
