import type { GlobalThemeOverrides } from 'naive-ui'

// The colors of TRAM, as in the docs (docs/content/stylesheets/extra.css):
// the yellow of the logo on Space Cadet slate.
export const tram = {
  yellow: '#fdd100',
  amber: '#fbbb09',
  amberDark: '#c58f00',
  amberText: '#8f6b00',
  slate: '#283044',
  slateLight: '#3b4662',
  slateDark: '#1d2333',
}

// Yellow is unreadable as text on white, so the light scheme uses the
// darkened amber of the docs for text and accents, and yellow only as the
// fill of primary buttons, with slate text like the docs' buttons.
export function themeOverrides(dark: boolean): GlobalThemeOverrides {
  const accent = dark
    ? { primaryColor: tram.yellow, primaryColorHover: tram.amber, primaryColorPressed: tram.amberDark, primaryColorSuppl: tram.amber }
    : { primaryColor: tram.amberDark, primaryColorHover: tram.amber, primaryColorPressed: tram.amberText, primaryColorSuppl: tram.amberDark }
  return {
    common: {
      ...accent,
      ...(dark
        ? {
            // The dark blue-gray of the docs' dark scheme instead of near-black.
            bodyColor: '#22262f',
            cardColor: '#272c38',
            modalColor: '#272c38',
            popoverColor: '#2d3240',
            tableColor: '#272c38',
            inputColor: '#2d3240',
          }
        : {}),
    },
    Button: {
      colorPrimary: tram.yellow,
      colorHoverPrimary: tram.amber,
      colorPressedPrimary: tram.amberDark,
      colorFocusPrimary: tram.amber,
      colorDisabledPrimary: tram.yellow,
      borderPrimary: `1px solid ${tram.yellow}`,
      borderHoverPrimary: `1px solid ${tram.amber}`,
      borderPressedPrimary: `1px solid ${tram.amberDark}`,
      borderFocusPrimary: `1px solid ${tram.amber}`,
      borderDisabledPrimary: `1px solid ${tram.yellow}`,
      textColorPrimary: tram.slate,
      textColorHoverPrimary: tram.slate,
      textColorPressedPrimary: tram.slate,
      textColorFocusPrimary: tram.slate,
      textColorDisabledPrimary: tram.slate,
    },
    Layout: {
      siderColorInverted: tram.slate,
      siderBorderColorInverted: tram.slateDark,
      headerColor: dark ? tram.slateDark : '#ffffff',
    },
    Menu: {
      itemColorActiveInverted: tram.slateLight,
      itemColorActiveHoverInverted: tram.slateLight,
      // Folded, the active item would be filled with the primary color, on
      // which the light icon is hardly visible; it looks as unfolded instead.
      itemColorActiveCollapsedInverted: tram.slateLight,
      itemTextColorActiveInverted: tram.yellow,
      itemTextColorActiveHoverInverted: tram.yellow,
      itemIconColorActiveInverted: tram.yellow,
      itemIconColorActiveHoverInverted: tram.yellow,
      itemTextColorHoverInverted: tram.yellow,
      itemIconColorHoverInverted: tram.yellow,
      itemTextColorChildActiveInverted: tram.yellow,
      itemColorHoverInverted: 'rgba(253, 209, 0, 0.08)',
    },
    Switch: { railColorActive: dark ? tram.yellow : tram.amberDark },
    Tabs: { tabTextColorActiveLine: dark ? tram.yellow : tram.amberDark, barColor: tram.yellow },
  }
}
