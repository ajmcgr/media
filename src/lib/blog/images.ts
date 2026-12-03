// Blog posts use deterministic CSS gradients in the application. Keep one
// gradient-only social fallback so shared links never expose legacy artwork.

export const BLOG_IMAGE_FALLBACK = "/blog-fallback.svg";

/** Absolute URL for social previews (X, LinkedIn, Facebook, Discord). */
export function blogOgImage(_slug?: string): string {
  const origin = typeof window !== "undefined" ? window.location.origin : "https://trymedia.ai";
  return `${origin}${BLOG_IMAGE_FALLBACK}`;
}
