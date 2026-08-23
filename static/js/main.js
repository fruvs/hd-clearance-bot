// static/js/main.js

// Shared UI helpers
function esc(s) {
  const d = document.createElement("div");
  d.textContent = s ?? "";
  return d.innerHTML;
}
function showToast(msg, success = true, ms = 5000) {
  const el = document.createElement("div");
  el.className = `alert alert-${success ? "success" : "danger"} alert-dismissible fade show position-fixed top-0 end-0 m-3`;
  el.style.zIndex = 1080;
  el.innerHTML = `${esc(msg)}<button type="button" class="btn-close" data-bs-dismiss="alert" aria-label="Close"></button>`;
  document.body.appendChild(el);
  setTimeout(() => el.remove(), ms);
}

// ─── BACK TO TOP ────────────────────────────────────────────────────────────────
const backToTopBtn = document.getElementById("backToTopBtn");
window.addEventListener("scroll", () => {
  if (!backToTopBtn) return;
  if (window.scrollY > 200) backToTopBtn.style.display = "block";
  else backToTopBtn.style.display = "none";
});
function scrollToTop() {
  window.scrollTo({ top: 0, behavior: "smooth" });
}

// ─── ON PAGE LOAD ───────────────────────────────────────────────────────────────
document.addEventListener("DOMContentLoaded", () => {
  // Keep modals attached to body to avoid z-index/stacking-context issues.
  document.querySelectorAll(".modal").forEach((modalEl) => {
    if (modalEl.parentElement !== document.body) {
      document.body.appendChild(modalEl);
    }
  });
  if (!document.querySelector(".modal.show")) {
    document.querySelectorAll(".modal-backdrop").forEach((el) => el.remove());
    document.body.classList.remove("modal-open");
    document.body.style.removeProperty("overflow");
    document.body.style.removeProperty("padding-right");
  }

  // PRODUCT PAGE
  if (document.getElementById("filters")) {
    initProductPage();
  }

  // MONITORED ITEMS PAGE
  if (document.getElementById("reset-all-btn")) {
    initMonitorPage();
  }

  // GLOBAL: close any open dropdowns on outside click
  document.addEventListener("click", (e) => {
    document.querySelectorAll(".custom-dropdown").forEach(dd => {
      if (!dd.contains(e.target)) dd.classList.remove("open");
    });
  });
});

// ─── PRODUCT PAGE FUNCTIONS ────────────────────────────────────────────────────
let productsData = [];
let displayedProducts = [];
let currentRenderLimit = 400;
const renderIncrement = 400;

function initProductPage() {
  fetchAndCombineProducts();

  // Discount, brand, store, price & inventory dropdowns all call applyFilters()
}

async function fetchAndCombineProducts() {
  try {
    const pathPart = window.location.pathname.split("/").pop();
    const uuidList = pathPart.split(",").map(u => u.trim()).filter(Boolean);
    let combined = [];

    const fetches = uuidList.map(uuid =>
      fetch(`/${uuid}.json`)
        .then(r => r.ok ? r.json() : [])
        .catch(() => [])
    );
    const results = await Promise.all(fetches);
    results.forEach(arr => {
      if (Array.isArray(arr)) combined.push(...arr);
    });

    // 1) drop inactive
    combined = combined.filter(p => p.anchorStoreStatusType !== "INACTIVE");
    // 2) drop 0% clearance
    combined = combined.filter(p => {
      if (p.Type !== "clearance") return true;
      const off = parseFloat((p["Percentage Off"]||"0%").replace("%",""))||0;
      return off > 0;
    });
    // 3) group by signature
    const grouped = {};
    for (const it of combined) {
      const key = [
        it.Type, it["Item ID"], it["Name"]?.toLowerCase(),
        it["Brand"]?.toLowerCase(), it["Clearance Price"],
        it["Percentage Off"], it["Original Price"]
      ].join("||");
      if (!grouped[key]) {
        const copy = {...it};
        copy.__storeDetails = [{
          storeId: it["Scanned Store"],
          aisleBay: it.AisleBay||{},
          mpiInStock: it["MPI In Stock"]
        }];
        grouped[key] = copy;
      } else {
        const g = grouped[key];
        if (!g.__storeDetails.some(s=>s.storeId===it["Scanned Store"])) {
          g.__storeDetails.push({
            storeId: it["Scanned Store"],
            aisleBay: it.AisleBay||{},
            mpiInStock: it["MPI In Stock"]
          });
        }
      }
    }
    let merged = Object.values(grouped);
    // 4) sort penny first then by discount desc
    merged.sort((a,b) => {
      if (a.Type==="penny" && b.Type!=="penny") return -1;
      if (a.Type!=="penny" && b.Type==="penny") return 1;
      const da = parseFloat((a["Percentage Off"]||"0%").replace("%",""))||0;
      const db = parseFloat((b["Percentage Off"]||"0%").replace("%",""))||0;
      return db - da;
    });

    productsData = merged;
    populateBrandFilter();
    populateStoreFilter();
    applyProductFilters();

  } catch(err) {
    console.error("fetchAndCombineProducts:", err);
  }
}

function applyProductFilters() {
  const selDisc   = document.querySelector('input[name="discount"]:checked')?.value||"";
  const selBrands = Array.from(document.querySelectorAll(".brandCheckbox:checked")).map(cb => cb.value);
  const selStores = Array.from(document.querySelectorAll(".storeCheckbox:checked")).map(cb => cb.value);
  const priceSort = document.querySelector('input[name="priceSort"]:checked')?.value||"";
  const invSort   = document.querySelector('input[name="inventorySort"]:checked')?.value||"";

  // filter
  displayedProducts = productsData.filter(p => {
    let ok = true;
    if (selDisc) {
      const d = parseFloat((p["Percentage Off"]||"0%").replace("%",""))||0;
      ok = ok && d >= +selDisc;
    }
    if (selBrands.length) ok = ok && selBrands.includes(p.Brand);
    if (selStores.length) {
      ok = ok && p.__storeDetails.some(s => selStores.includes(s.storeId));
    }
    return ok;
  });

  // price sort
  if (priceSort) {
    displayedProducts.sort((a,b) => {
      const pa = parseFloat(a["Original Price"]?.replace("$",""))||Infinity;
      const pb = parseFloat(b["Original Price"]?.replace("$",""))||Infinity;
      return priceSort==="lowToHigh" ? pa-pb : pb-pa;
    });
  }
  // inventory sort
  if (invSort) {
    displayedProducts.sort((a,b) => {
      const sa = a.__storeDetails.reduce((sum,s)=>sum+(s.mpiInStock||0),0);
      const sb = b.__storeDetails.reduce((sum,s)=>sum+(s.mpiInStock||0),0);
      return invSort==="lowToHigh" ? sa-sb : sb-sa;
    });
  }

  currentRenderLimit = renderIncrement;
  renderProducts();
}

function renderProducts() {
  const container = document.getElementById("products-container");
  if (!displayedProducts.length) {
    container.innerHTML = `<p class="text-center text-white">No products match filters.</p>`;
    return;
  }
  const slice = displayedProducts.slice(0, currentRenderLimit);
  let html = '<div class="row row-cols-2 row-cols-md-3 row-cols-lg-4 g-4">';
  for (let idx = 0; idx < slice.length; idx++) {
    const p = slice[idx];
    const discStr = p["Percentage Off"] || "0%";
    const discVal = parseFloat(discStr.replace("%", "")) || 0;
    const cls = getDiscountClass(discVal);
    const storeList = (p.__storeDetails || []).map(s => esc(String(s.storeId))).join(", ");
    const totalMPI = (p.__storeDetails || []).reduce((sum, s) => sum + (s.mpiInStock || 0), 0);
    const imgSrc = esc(p.Images?.[0] || 'https://via.placeholder.com/400');
    const name = esc(p.Name || 'Unknown');
    const brand = esc(p.Brand || '');
    const orig = esc(p["Original Price"] || 'N/A');
    const clr  = esc(p["Clearance Price"] || 'N/A');

    html += `
      <div class="col">
        <div class="card h-100">
          <img loading="lazy" width="400" height="300" src="${imgSrc}"
               class="card-img-top" alt="${name}">
          <div class="card-body">
            <h5 class="card-title">${name}</h5>
            <h6 class="card-subtitle mb-2">${brand}</h6>
            <p class="mb-1"><strong>Orig:</strong> ${orig}</p>
            <p class="mb-1"><strong>Clr:</strong> ${clr}</p>
            <p class="mb-1"><strong>Stock:</strong> ${totalMPI}</p>
            <p class="mb-1"><strong>Stores:</strong> ${storeList}</p>
            <span class="discount-badge ${cls}">${esc(discStr)} OFF</span>
            <button class="btn btn-sm btn-primary mt-2" onclick="showInfo(${idx})">
              Show Info
            </button>
          </div>
        </div>
      </div>`;
  }
  html += "</div>";
  if (displayedProducts.length > currentRenderLimit) {
    html += `
      <div class="text-center my-4">
        <button class="btn btn-secondary" onclick="loadMore()">Load More</button>
      </div>`;
  }
  container.innerHTML = html;
}

function loadMore() {
  currentRenderLimit += renderIncrement;
  renderProducts();
}

function showInfo(idx) {
  const p = displayedProducts[idx];
  const body = document.getElementById("infoModalBody");
  let details = "";
  for (const d of p.__storeDetails || []) {
    const aisle = d.aisleBay?.Aisle || "";
    const bay   = d.aisleBay?.Bay   || "";
    const loc   = (aisle || bay) ? `Aisle ${aisle}, Bay ${bay}` : "No Aisle Info";
    const qty   = d.mpiInStock ?? 0;
    details += `
      <div class="border rounded p-2 mb-2 text-light">
        <p><strong>Store:</strong> ${esc(String(d.storeId))}</p>
        <p><strong>Aisle/Bay:</strong> ${esc(loc)}</p>
        <p><strong>Qty:</strong> ${esc(String(qty))}</p>
      </div>`;
  }
  body.innerHTML = `
    <div class="py-4 text-light">
      <p><strong>Type:</strong> ${esc(p.Type || '')}</p>
      <p><strong>Item ID:</strong> ${esc(p["Item ID"] || '')}</p>
      <p><strong>Store SKU:</strong> ${esc(p["Store SKU Number"] || '')}</p>
    </div><hr/>
    <h5 class="text-light">Stock Details</h5>
    ${details}`;
  new bootstrap.Modal(document.getElementById("infoModal")).show();
}

function getDiscountClass(d) {
  if (d >= 75) return "high-discount";
  if (d >= 60) return "medium-discount";
  if (d >   0) return "low-discount";
  return "no-discount";
}

function populateBrandFilter() {
  const bf = document.getElementById("brandFilter");
  bf.querySelectorAll(".dropdown-item:not(.filter-buttons)").forEach(n => n.remove());
  const brands = [...new Set(productsData.map(p => p.Brand))].sort();
  brands.forEach(b => {
    const lbl = document.createElement("label");
    lbl.className = "dropdown-item";
    const input = document.createElement("input");
    input.type = "checkbox";
    input.className = "brandCheckbox";
    input.value = b;
    input.checked = true;
    input.addEventListener("change", applyProductFilters);
    lbl.appendChild(input);
    lbl.appendChild(document.createTextNode(" " + (b ?? "")));
    bf.appendChild(lbl);
  });
}

function populateStoreFilter() {
  const sf = document.getElementById("storeFilter");
  sf.querySelectorAll(".dropdown-item:not(.filter-buttons)").forEach(n => n.remove());
  const stores = [...new Set(productsData.flatMap(p => p.__storeDetails.map(s => s.storeId)))].sort();
  stores.forEach(s => {
    const lbl = document.createElement("label");
    lbl.className = "dropdown-item";
    const input = document.createElement("input");
    input.type = "checkbox";
    input.className = "storeCheckbox";
    input.value = s;
    input.checked = true;
    input.addEventListener("change", applyProductFilters);
    lbl.appendChild(input);
    lbl.appendChild(document.createTextNode(" Store " + String(s)));
    sf.appendChild(lbl);
  });
}

// ─── MONITORED ITEMS PAGE ───────────────────────────────────────────────────────
function initMonitorPage() {
  // Populate store filter
  populateStoreFilters();
  // Wire search box
  document.getElementById("search-input")
          .addEventListener("input", applyMonitoredFilters);
  // Wire reset button & modal
  const resetBtn = document.getElementById("reset-all-btn");
  const resetModal = new bootstrap.Modal(document.getElementById("resetModal"));
  resetBtn.addEventListener("click", ()=> resetModal.show());
  document.getElementById("confirm-reset-btn").addEventListener("click", () => {
    fetch("/clearwatch", {
      method: "POST",
      credentials: "same-origin",
      headers: { "X-CSRF-Token": window.CSRF_TOKEN || "" }
    })
      .then(r=>r.json())
      .then(j=>{
        if (j.status==="ok") location.reload();
      })
      .catch(console.error);
  });
}

function populateStoreFilters() {
  const items = Array.from(document.querySelectorAll(".watch-item"));
  const stores = [...new Set(items.map(el=>el.dataset.store))].sort();
  const menu   = document.getElementById("store-menu");
  stores.forEach(s => {
    const div = document.createElement("div");
    div.className = "form-check mb-1";
    div.innerHTML = `
      <input class="form-check-input storeCheckbox" type="checkbox" value="${s}" checked>
      <label class="form-check-label text-light">Store ${s}</label>`;
    menu.appendChild(div);
  });
  document.getElementById("store-count").textContent = stores.length;
  // wire them
  document.querySelectorAll("#store-menu .storeCheckbox")
    .forEach(cb => cb.addEventListener("change", applyMonitoredFilters));
}

function applyMonitoredFilters() {
  const q = document.getElementById("search-input").value.toLowerCase();
  const allowed = Array.from(
    document.querySelectorAll("#store-menu .storeCheckbox:checked")
  ).map(cb=>cb.value);

  document.querySelectorAll(".watch-item").forEach(el => {
    const name  = el.dataset.name.toLowerCase();
    const brand = el.dataset.brand.toLowerCase();
    const store = el.dataset.store;
    const matchText  = !q || name.includes(q) || brand.includes(q);
    const matchStore = !allowed.length || allowed.includes(store);
    el.style.display = (matchText && matchStore) ? "" : "none";
  });
}// Calls your Flask route to clear all entries, then reloads
function resetAll() {
    if (!confirm("Really reset all monitored items?")) return;
    fetch("/clearwatch", {
      method: "POST",
      credentials: "same-origin",
      headers: { "X-CSRF-Token": window.CSRF_TOKEN || "" }
    })
      .then(() => location.reload())
      .catch(console.error);
  }

 
