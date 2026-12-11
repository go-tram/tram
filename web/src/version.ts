// The version of the dispatcher whose UI this is: the build of the image bakes
// it in (Dockerfile), so the sidebar shows it; without one, e.g. pnpm dev,
// it is "dev".
declare const __TRAM_VERSION__: string

export const dispatcherVersion = __TRAM_VERSION__

// tagOf is the version an image names: the tag after its last colon, the
// digest after its @, or the last part of a repository without either.
export function tagOf(image: string): string {
  const at = image.lastIndexOf('@')
  if (at >= 0) return image.slice(at + 1)
  const colon = image.lastIndexOf(':')
  if (colon > image.lastIndexOf('/')) return image.slice(colon + 1)
  return image.slice(image.lastIndexOf('/') + 1)
}
