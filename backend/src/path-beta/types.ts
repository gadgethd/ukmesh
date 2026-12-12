import type { ChampionPriors } from '../path-shared/priors.js';

export type MeshNode = {
  node_id: string;
  name: string | null;
  lat: number | null;
  lon: number | null;
  iata: string | null;
  role: number | null;
  elevation_m: number | null;
  last_seen: string | null;
};

export type LinkMetrics = {
  observed_count: number;
  multibyte_observed_count: number;
  neighbor_report_count?: number;
  neighbor_best_snr_db?: number | null;
  itm_path_loss_db: number | null;
  itm_viable: boolean | null;
  count_a_to_b: number | null;
  count_b_to_a: number | null;
};

export type PathLearningModel = {
  champion?: ChampionPriors;
  prefixProbabilities: Map<string, number>;
  transitionProbabilities: Map<string, number>;
  edgeScores: Map<string, number>;
  motifProbabilities: Map<string, number>;
  confidenceScale: number;
  confidenceBias: number;
  bucketHours: number;
};


export type PathPacket = {
  direction?: string | null;
  route_type?: number | null;
  packet_hash: string;
  rx_node_id: string | null;
  src_node_id: string | null;
  packet_type: number | null;
  hop_count: number | null;
  path_hashes: string[] | null;
  path_hash_size_bytes: number | null;
};

export type ObserverHopHint = {
  observerNode: MeshNode;
  hopCount: number;
  hopDelta: number;
};

export type BetaResolveContext = {
  loadedAt: number;
  visibilityGeneration: number;
  restrictToBritishIsles?: boolean;
  nodesById: Map<string, MeshNode>;
  /** Shared-decoder candidates with valid coordinates, prefiltered once per context refresh. */
  repeaterNodes: MeshNode[];
  linkMetrics: Pick<ReadonlyMap<string, LinkMetrics>, 'get' | 'size'>;
  /** ML mapping from 1-byte path hash prefix to likely node IDs. */
  learningModel: PathLearningModel;
};
