// English (default) or Vietnamese. Both texts of a phrase stand side by side where they are used: L('Beds', 'Giường').
export const LANG = (() => { try { return localStorage.getItem('hospital-lang') === 'vi' ? 'vi' : 'en'; } catch { return 'en'; } })();
export const LOCALE = LANG === 'vi' ? 'vi-VN' : 'en-GB';
export const L = (en, vi) => LANG === 'vi' ? vi : en;
/** {code: [English, Vietnamese]} -> {code: text} */
export const table = pairs => Object.fromEntries(Object.entries(pairs).map(([code, [en, vi]]) => [code, L(en, vi)]));
export function switchLanguage() {
  try { localStorage.setItem('hospital-lang', LANG === 'vi' ? 'en' : 'vi'); } catch { /* private window: the page stays in this language */ }
  location.reload();
}
