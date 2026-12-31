// Open any collapsed dropdowns containing the element a link points at, so that links to
// individual rows of the collapsible tables show the row they refer to.
function openDropdownsForAnchor() {
  if (!window.location.hash) {
    return;
  }
  const target = document.getElementById(decodeURIComponent(window.location.hash.slice(1)));
  if (!target) {
    return;
  }
  for (let el = target.closest("details"); el; el = el.parentElement.closest("details")) {
    el.open = true;
  }
  target.scrollIntoView();
}

window.addEventListener("DOMContentLoaded", openDropdownsForAnchor);
window.addEventListener("hashchange", openDropdownsForAnchor);
