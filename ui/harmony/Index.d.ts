export declare class SearchSession {
  constructor();
  start(query: string): boolean;
  more(): boolean;
  reset(): boolean;
  enableMetrics(enabled: boolean): void;
  drainMetrics(): string;
  nextJson(): Promise<string | null>;
  shutdown(): Promise<void>;
}
