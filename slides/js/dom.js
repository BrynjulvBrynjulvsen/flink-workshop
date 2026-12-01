// Keep unchanged observations in place (including text selection and scroll position).
const rendered = new WeakMap();
export function setText(element, value) {
  if (element.textContent !== value) element.textContent = value;
}
export function renderChanged(element, value, build) {
  const signature = JSON.stringify(value);
  if (rendered.get(element) === signature) return;
  element.replaceChildren(build());
  rendered.set(element, signature);
}
