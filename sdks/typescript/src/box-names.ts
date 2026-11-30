/** Box refuses names with slashes, surrounding spaces, `.` and `..`, or above 255 characters. */
export function assertBoxFileName(name: string): void {
  if (
    typeof name !== "string"
    || !name
    || name !== name.trim()
    || name.length > 255
    || /[/\\]/.test(name)
    || name === "."
    || name === ".."
  ) {
    throw new Error(`"${name}" is not a valid Box file name.`);
  }
}
