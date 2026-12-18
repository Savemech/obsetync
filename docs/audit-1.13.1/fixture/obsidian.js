Object.assign(HTMLElement.prototype, {
  empty() {
    this.replaceChildren();
  },
  setText(text) {
    this.textContent = text;
  },
  addClass(c) {
    this.classList.add(c);
  },
  createEl(tag, opt = {}) {
    const el = document.createElement(tag);
    this.append(el);
    if (typeof opt === "string") el.className = opt;
    else {
      if (opt.cls) el.className = opt.cls;
      if (opt.text) el.textContent = opt.text;
      if (opt.type) el.type = opt.type;
    }
    return el;
  },
  createDiv(opt) {
    return this.createEl("div", opt);
  },
  createSpan(opt) {
    return this.createEl("span", opt);
  }
});
const main = document.querySelector("main");
export class PluginSettingTab {
  constructor(app) {
    this.app = app;
    this.containerEl = main;
  }
  hide() {
  }
}
export class Modal {
  constructor(app) {
    this.app = app;
    this.titleEl = main.createEl("h2");
    this.contentEl = main.createDiv("modal-content");
  }
  open() {
    this.onOpen();
  }
  close() {
    this.onClose();
    this.titleEl.empty();
  }
}
export class Notice {
  constructor(text) {
    main.createEl("output", { text });
  }
}
export class App {
}
export class Setting {
  constructor(el) {
    this.el = el.createDiv("setting-item");
    const info = this.el.createDiv("setting-item-info");
    this.title = info.createDiv("setting-item-name");
    this.desc = info.createDiv("setting-item-description");
    this.controls = this.el.createDiv("setting-item-control");
  }
  setHeading() {
    this.el.addClass("setting-item-heading");
    return this;
  }
  setName(text) {
    this.title.setText(text);
    return this;
  }
  setDesc(text) {
    this.desc.setText(text);
    return this;
  }
  control(tag, fn, type) {
    const el = this.controls.createEl(tag, { type });
    const port = {
      buttonEl: el,
      inputEl: el,
      setButtonText(text) {
        el.setText(text);
        return this;
      },
      setValue(v) {
        if (type === "checkbox") el.checked = !!v;
        else el.value = v;
        return this;
      },
      setCta() {
        el.addClass("mod-cta");
        return this;
      },
      removeCta() {
        el.classList.remove("mod-cta");
        return this;
      },
      setWarning() {
        el.addClass("mod-warning");
        return this;
      },
      setPlaceholder(t) {
        el.placeholder = t;
        return this;
      },
      addOption(v, txt) {
        let o = el.createEl("option", { text: txt });
        o.value = v;
        return this;
      },
      onChange(cb) {
        el.oninput = () => cb(type === "checkbox" ? el.checked : el.value);
        return this;
      },
      onClick(cb) {
        el.onclick = cb;
        return this;
      }
    };
    fn(port);
    return this;
  }
  addText(fn) {
    return this.control("input", fn, "text");
  }
  addToggle(fn) {
    return this.control("input", fn, "checkbox");
  }
  addTextArea(fn) {
    return this.control("textarea", fn);
  }
  addDropdown(fn) {
    return this.control("select", fn);
  }
  addButton(fn) {
    return this.control("button", fn);
  }
}
