// Add a menu to the header for switching between versions of the documentation. It lists
// the versions in available_versions.json on our gh-pages branch, which is shared by all
// versions of the site. It opens the same page in the other version.
const VERSIONS_URL = "https://docs.catalyst.coop/pudl/available_versions.json";
// Pages are published at /pudl/en/<version>/<page>
const [, current, page] =
  window.location.pathname.match(/^\/pudl\/en\/([^/]+)\/(.*)/) ?? [];

function link({ version, name, url }) {
  const a = document.createElement("a");
  a.className = "md-version__link";
  a.href = url;
  a.textContent = name ?? version;
  a.addEventListener("click", async (event) => {
    if (!page || event.ctrlKey || event.metaKey || event.shiftKey) return;
    event.preventDefault();
    // An older version might not have this page, so fall back to its home page.
    const samePage = new URL(page, url);
    const found = await fetch(samePage, { method: "HEAD" }).then(
      (response) => response.ok,
      () => false,
    );
    window.location.href = found ? samePage : url;
  });
  return a;
}

function addSwitcher(versions) {
  const topic = document.querySelector(".md-header__topic");
  if (!topic || topic.querySelector(".md-version")) return;

  const menu = document.createElement("div");
  menu.className = "md-version";
  const button = document.createElement("button");
  button.className = "md-version__current";
  button.setAttribute("aria-label", "Select version");
  button.textContent = `Version: ${current ?? "local build"}`;
  const list = document.createElement("ul");
  list.className = "md-version__list";
  for (const version of versions) {
    const item = document.createElement("li");
    item.className = "md-version__item";
    item.append(link(version));
    list.append(item);
  }
  menu.append(button, list);
  topic.append(menu);
}

fetch(VERSIONS_URL)
  .then((response) => response.json())
  .then((versions) => {
    // Zensical replaces parts of the page when it's navigated without a full reload.
    if (window.document$) window.document$.subscribe(() => addSwitcher(versions));
    else addSwitcher(versions);
  })
  .catch(() => console.warn("Couldn't load the list of documentation versions."));
