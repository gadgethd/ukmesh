export type Studio = {
  show(mode: string, board: string, pixels: string, transition: boolean): void;
  refresh(): void;
  dispose(): void;
};
export function createStudio(canvas: HTMLCanvasElement, context: WebGL2RenderingContext, guide: HTMLElement,
  theme: { base: string; text: string; accent: string; font: string }): Studio;
