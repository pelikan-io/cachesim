//! Model geometry: KV bytes per token and recurrent-state bytes per sequence
//! of a model, and how tensor parallelism splits them into per-rank objects.

use std::path::Path;

use serde_json::Value;

use crate::Error;

// ---------------------------------------------------------------------------
// Model sizes
// ---------------------------------------------------------------------------

/// Bytes per element for the dtype names accepted in a model config or
/// `--kv-dtype`.
pub fn dtype_bytes(name: &str) -> Option<u64> {
    match name {
        "bfloat16" | "float16" => Some(2),
        "float32" => Some(4),
        "fp8" | "float8_e4m3fn" => Some(1),
        _ => None,
    }
}

/// Dtype names accepted by [`dtype_bytes`].
pub const DTYPE_NAMES: &[&str] = &["bfloat16", "float16", "float32", "fp8", "float8_e4m3fn"];

/// KV-cache sizes of one model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelSizes {
    /// KV bytes per token, summed over all full-attention layers (all ranks).
    pub kv_bytes_per_token: u64,
    /// Recurrent-state bytes per sequence, summed over all linear-attention
    /// layers (all ranks). Zero for models without linear attention.
    pub state_bytes_per_sequence: u64,
    /// Multi-head latent attention: only the first tensor-parallel rank stores.
    pub mla: bool,
    /// Full-attention layer count, when known from a config.
    pub full_attention_layers: Option<u64>,
    /// Linear-attention layer count, when known from a config.
    pub linear_attention_layers: Option<u64>,
    /// `num_key_value_heads`, when known from a config. Bounds how many ways
    /// tensor parallelism splits the KV (see [`Geometry`]).
    pub kv_heads: Option<u64>,
    /// `linear_num_value_heads`, when known from a config. Tensor parallelism
    /// must divide it.
    pub state_heads: Option<u64>,
    /// `num_attention_heads`, when known from a config. Tensor parallelism
    /// must divide it.
    pub attention_heads: Option<u64>,
    /// Width of the linear-attention convolution input,
    /// `2 × linear_num_key_heads × linear_key_head_dim +
    /// linear_num_value_heads × linear_value_head_dim`, when known from a
    /// config. Tensor parallelism must divide it.
    pub state_conv_dim: Option<u64>,
    /// Per-layer page dimensions of a hybrid model, from a config; used only
    /// to compute vLLM's block size ([`Geometry::vllm_block_size`]).
    pub hybrid_pages: Option<HybridPages>,
}

/// Per-layer quantities vLLM uses to size a hybrid model's attention and
/// recurrent-state pages (all ranks; [`Geometry::vllm_block_size`] splits
/// them).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HybridPages {
    /// `num_key_value_heads`.
    pub kv_heads: u64,
    /// K and V bytes of one head for one token: `2 × head_dim × KV dtype`.
    pub kv_head_bytes_per_token: u64,
    /// Linear-attention convolution width (see
    /// [`ModelSizes::state_conv_dim`]).
    pub conv_dim: u64,
    /// Tokens of convolution state: `linear_conv_kernel_dim - 1` (the
    /// kernel width defaults to 4 when the config omits it, as the
    /// Qwen3-Next and Qwen3.5 config classes do).
    pub conv_state_tokens: u64,
    /// Bytes per element of the convolution state (the model dtype).
    pub conv_dtype_bytes: u64,
    /// `linear_num_value_heads`.
    pub value_heads: u64,
    /// Recurrent-state bytes of one value head:
    /// `linear_key_head_dim × linear_value_head_dim × state dtype`.
    pub recurrent_bytes_per_value_head: u64,
}

impl ModelSizes {
    /// Sizes given directly rather than derived from a config.
    pub fn explicit(kv_bytes_per_token: u64, state_bytes_per_sequence: u64) -> Self {
        Self {
            kv_bytes_per_token,
            state_bytes_per_sequence,
            mla: false,
            full_attention_layers: None,
            linear_attention_layers: None,
            kv_heads: None,
            state_heads: None,
            attention_heads: None,
            state_conv_dim: None,
            hybrid_pages: None,
        }
    }

    /// Read a Hugging Face `config.json` and derive the sizes.
    pub fn from_config_file(path: impl AsRef<Path>, kv_dtype: Option<&str>) -> Result<Self, Error> {
        let path = path.as_ref();
        Self::from_config_bytes(&std::fs::read(path)?, kv_dtype).map_err(|e| match e {
            Error::InvalidFormat(m) => Error::InvalidFormat(format!("{}: {m}", path.display())),
            e => e,
        })
    }

    /// Parse the bytes of a Hugging Face `config.json` and derive the sizes.
    pub fn from_config_bytes(bytes: &[u8], kv_dtype: Option<&str>) -> Result<Self, Error> {
        let config: Value =
            serde_json::from_slice(bytes).map_err(|e| bad_config(&e.to_string()))?;
        Self::from_config(&config, kv_dtype)
    }

    /// Derive the sizes from a parsed Hugging Face `config.json`.
    ///
    /// Fields are read from `text_config` when present (multimodal configs),
    /// otherwise from the top level.
    ///
    /// * Full-attention layers: the `"full_attention"` entries of
    ///   `layer_types`; else `num_hidden_layers / full_attention_interval`;
    ///   else all of `num_hidden_layers`. The rest are linear-attention layers.
    ///   A `layer_types` entry other than `"full_attention"` or
    ///   `"linear_attention"`, a `sliding_window` without `layer_types`, or a
    ///   Mamba-style hybrid layout (`hybrid_override_pattern`,
    ///   `layers_block_type`) is an error, since those layers cannot be sized
    ///   here.
    /// * KV bytes per token: full layers × `num_key_value_heads` × `head_dim`
    ///   (default `hidden_size / num_attention_heads`) × 2 (K and V) × dtype
    ///   bytes. MLA models (`kv_lora_rank` set): full layers ×
    ///   (`kv_lora_rank` + `qk_rope_head_dim`) × dtype bytes.
    /// * KV dtype: `kv_dtype`, else `torch_dtype` (text config, then top
    ///   level), else `dtype` (same order), else bfloat16.
    /// * MLA with linear-attention layers is an error: vLLM's block size for
    ///   a hybrid model is derived here from per-head attention pages
    ///   ([`Geometry::vllm_block_size`]), which MLA does not have.
    /// * State bytes per sequence: linear layers × `linear_num_value_heads` ×
    ///   `linear_key_head_dim` × `linear_value_head_dim` × state dtype bytes.
    ///   The state dtype is `mamba_ssm_dtype` whenever the config sets it
    ///   (broader than vLLM, where only the Qwen3.5 config class copies it),
    ///   else the model dtype
    ///   (`torch_dtype`, else `dtype`, else bfloat16; not `kv_dtype`).
    ///
    /// Products that overflow `u64` are an error.
    pub fn from_config(config: &Value, kv_dtype: Option<&str>) -> Result<Self, Error> {
        let t = config.get("text_config").unwrap_or(config);
        let layers = req_u64(t, "num_hidden_layers")?;

        for key in ["hybrid_override_pattern", "layers_block_type"] {
            if t.get(key).is_some_and(|v| !v.is_null()) {
                return Err(bad_config(&format!(
                    "{key} (Mamba-style hybrid layers) is not supported"
                )));
            }
        }

        let full = match t.get("layer_types").and_then(Value::as_array) {
            Some(types) if !types.is_empty() => {
                if types.len() as u64 != layers {
                    return Err(bad_config(&format!(
                        "layer_types has {} entries but num_hidden_layers is {layers}",
                        types.len()
                    )));
                }
                let mut full = 0;
                for x in types {
                    match x.as_str() {
                        Some("full_attention") => full += 1,
                        Some("linear_attention") => {}
                        _ => {
                            return Err(bad_config(&format!(
                                "unsupported layer_types entry {x} (only full_attention \
                                 and linear_attention can be sized)"
                            )))
                        }
                    }
                }
                full
            }
            _ if t.get("sliding_window").is_some_and(|v| {
                !v.is_null() && t.get("use_sliding_window") != Some(&Value::Bool(false))
            }) =>
            {
                return Err(bad_config(
                    "sliding_window without layer_types: sliding-window layers cannot be sized",
                ));
            }
            _ => match opt_u64(t, "full_attention_interval")? {
                Some(interval) if interval > 0 => layers / interval,
                _ => layers,
            },
        };
        let linear = layers.checked_sub(full).ok_or_else(|| {
            bad_config(&format!(
                "{full} full-attention layers exceed num_hidden_layers ({layers})"
            ))
        })?;

        let model_dtype = ["torch_dtype", "dtype"]
            .iter()
            .flat_map(|k| [t.get(*k), config.get(*k)])
            .flatten()
            .find_map(|v| v.as_str())
            .unwrap_or("bfloat16");
        let dtype = kv_dtype.unwrap_or(model_dtype);
        let dt =
            dtype_bytes(dtype).ok_or_else(|| bad_config(&format!("unknown dtype {dtype:?}")))?;

        let kv_lora_rank = opt_u64(t, "kv_lora_rank")?.filter(|&r| r > 0);
        if kv_lora_rank.is_some() && linear > 0 {
            return Err(bad_config(&format!(
                "kv_lora_rank (MLA) with {linear} linear-attention layers: a hybrid model's \
                 pages cannot be sized for MLA attention"
            )));
        }
        let mut kv_head_bytes_per_token = None;
        let kv_bytes_per_token = match kv_lora_rank {
            Some(rank) => {
                let latent = rank
                    .checked_add(req_u64(t, "qk_rope_head_dim")?)
                    .ok_or_else(overflow)?;
                product(&[full, latent, dt])?
            }
            None => {
                let head_dim = match opt_u64(t, "head_dim")?.filter(|&h| h > 0) {
                    Some(h) => h,
                    None => req_u64(t, "hidden_size")?
                        .checked_div(req_u64(t, "num_attention_heads")?)
                        .ok_or_else(|| bad_config("num_attention_heads is 0"))?,
                };
                kv_head_bytes_per_token = Some(product(&[head_dim, 2, dt])?);
                product(&[full, req_u64(t, "num_key_value_heads")?, head_dim, 2, dt])?
            }
        };
        let kv_heads = match kv_lora_rank {
            Some(_) => None,
            None => Some(req_u64(t, "num_key_value_heads")?),
        };

        let attention_heads = opt_u64(t, "num_attention_heads")?;
        let (state_heads, state_conv_dim) = if linear > 0 {
            let v_heads = req_u64(t, "linear_num_value_heads")?;
            let k_part = product(&[
                2,
                req_u64(t, "linear_num_key_heads")?,
                req_u64(t, "linear_key_head_dim")?,
            ])?;
            let v_part = product(&[v_heads, req_u64(t, "linear_value_head_dim")?])?;
            let conv_dim = k_part.checked_add(v_part).ok_or_else(overflow)?;
            (Some(v_heads), Some(conv_dim))
        } else {
            (None, None)
        };
        let mut state_dtype_bytes = None;
        let state_bytes_per_sequence = if linear > 0 {
            // Without mamba_ssm_dtype the state takes the model dtype. vLLM
            // v0.31 (db9527a), vllm/model_executor/layers/mamba/mamba_utils.py:98-110:
            // with mamba_ssm_cache_dtype "auto" the SSM state uses the conv-state
            // dtype, which defaults to the model dtype; Qwen3-Next's gated delta
            // net takes this path (models/qwen3_next.py:879-887). Qwen3.5 instead
            // copies the config's mamba_ssm_dtype (models/config.py:819-843).
            let sdtype = t
                .get("mamba_ssm_dtype")
                .and_then(Value::as_str)
                .unwrap_or(model_dtype);
            let sdt = dtype_bytes(sdtype)
                .ok_or_else(|| bad_config(&format!("unknown state dtype {sdtype:?}")))?;
            state_dtype_bytes = Some(sdt);
            product(&[
                linear,
                req_u64(t, "linear_num_value_heads")?,
                req_u64(t, "linear_key_head_dim")?,
                req_u64(t, "linear_value_head_dim")?,
                sdt,
            ])?
        } else {
            0
        };

        let hybrid_pages = match (
            kv_heads,
            kv_head_bytes_per_token,
            state_conv_dim,
            state_dtype_bytes,
        ) {
            (Some(kv_heads), Some(kv_head_bytes_per_token), Some(conv_dim), Some(sdt)) => {
                let kernel = opt_u64(t, "linear_conv_kernel_dim")?.unwrap_or(4);
                let conv_dtype_bytes = dtype_bytes(model_dtype)
                    .ok_or_else(|| bad_config(&format!("unknown dtype {model_dtype:?}")))?;
                Some(HybridPages {
                    kv_heads,
                    kv_head_bytes_per_token,
                    conv_dim,
                    conv_state_tokens: kernel.saturating_sub(1),
                    conv_dtype_bytes,
                    value_heads: req_u64(t, "linear_num_value_heads")?,
                    recurrent_bytes_per_value_head: product(&[
                        req_u64(t, "linear_key_head_dim")?,
                        req_u64(t, "linear_value_head_dim")?,
                        sdt,
                    ])?,
                })
            }
            _ => None,
        };

        Ok(Self {
            kv_bytes_per_token,
            state_bytes_per_sequence,
            mla: kv_lora_rank.is_some(),
            full_attention_layers: Some(full),
            linear_attention_layers: Some(linear),
            kv_heads,
            state_heads,
            attention_heads,
            state_conv_dim,
            hybrid_pages,
        })
    }
}

fn opt_u64(v: &Value, key: &str) -> Result<Option<u64>, Error> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(x) => x
            .as_u64()
            .map(Some)
            .ok_or_else(|| bad_config(&format!("{key} is not a non-negative integer: {x}"))),
    }
}

fn req_u64(v: &Value, key: &str) -> Result<u64, Error> {
    opt_u64(v, key)?.ok_or_else(|| bad_config(&format!("missing {key}")))
}

/// Product of `factors`, or an error if it overflows `u64`.
fn product(factors: &[u64]) -> Result<u64, Error> {
    factors
        .iter()
        .try_fold(1u64, |acc, &f| acc.checked_mul(f))
        .ok_or_else(overflow)
}

pub(crate) fn overflow() -> Error {
    Error::InvalidFormat("kvtrace: a size computation overflows u64".into())
}

fn bad_config(msg: &str) -> Error {
    Error::InvalidFormat(format!("model config: {msg}"))
}

// ---------------------------------------------------------------------------
// Hybrid-model state
// ---------------------------------------------------------------------------

/// When a hybrid model's recurrent-state snapshot is stored. A snapshot is
/// the linear-attention layers' recurrent state at one token position, the
/// state a later request needs to resume computing there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StateMode {
    /// At the chunks where a scheduler step of the request ends, as vLLM
    /// v0.31 schedules one request alone (the default; see
    /// [`ObjectMapper`](crate::ObjectMapper) and [`Prefill`](crate::Prefill)).
    /// The step budget is [`Geometry::max_num_batched_tokens`].
    Steps,
    /// One snapshot at each request's last chunk, whatever the prompt length
    /// and step budget. Not what vLLM does: a prompt longer than one step
    /// gets several snapshots, and a prompt whose tail after its last full
    /// chunk holds a whole block gets none at that chunk.
    PerRequest,
    /// A snapshot at every chunk (an upper bound; vLLM's
    /// `mamba_cache_mode="all"` snapshots every block, but sizes its blocks
    /// differently, which is not modelled).
    PerChunk,
}

impl StateMode {
    /// Name used on the command line and in trace metadata.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Steps => "steps",
            Self::PerRequest => "per-request",
            Self::PerChunk => "per-chunk",
        }
    }
}

/// Where a hybrid model's recurrent-state snapshot is stored. Both are
/// LMCache v0.5.5 multiprocess-server layouts, chosen by its
/// `--separate-object-groups` flag (`lmcache/v1/multiprocess/config.py:401-407`).
/// [`Geometry::new`] picks [`Separate`](Self::Separate) for a model with
/// recurrent state, because LMCache's documentation requires that flag for
/// hybrid models (`docs/source/mp/hybrid_models.rst:123-128`,
/// `docs/source/mp/configuration.rst:184`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateLayout {
    /// `--no-separate-object-groups` (the server's flag default): one object
    /// per chunk and rank holding the attention KV and one recurrent page
    /// per linear-attention layer, stored at every chunk whether or not the
    /// page holds a snapshot ([`ObjectKind::KvWithState`](crate::ObjectKind::KvWithState)
    /// when it does, [`ObjectKind::Kv`](crate::ObjectKind::Kv) when it does
    /// not; one size either way). Where it does not, the pages are copied
    /// from vLLM's null block (block 0, which belongs to no request).
    /// LMCache's lookup does not check for a snapshot with this layout, so
    /// a hit can end at a chunk whose pages came from the null block, and
    /// vLLM resumes from those bytes.
    Combined,
    /// `--separate-object-groups`, the default for a model with recurrent
    /// state: the recurrent pages are their own object
    /// ([`ObjectKind::State`](crate::ObjectKind::State)), stored at the
    /// chunks that hold a snapshot. With two or more blocks per chunk
    /// LMCache can also store one that holds the null block's bytes, which
    /// is not modelled (see the [`objects`](crate::objects) module docs).
    Separate,
}

impl StateLayout {
    /// Name used on the command line and in trace metadata.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Combined => "combined",
            Self::Separate => "separate",
        }
    }
}

/// Kernel block alignment assumed for vLLM's hybrid block size
/// ([`Geometry::vllm_block_size`]): the FlashAttention backend's
/// `MultipleOf(16)` and vLLM's default 16-token block.
pub const VLLM_KERNEL_ALIGNMENT: u64 = 16;

/// How LMCache lays out a hybrid model's chunk objects for one geometry and
/// chunk length; see [`Geometry::hybrid_layout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct HybridLayout {
    /// vLLM's block size in tokens. A chunk is a whole number of blocks.
    pub block_tokens: u64,
    /// Bytes of recurrent pages one rank stores per chunk: one page per
    /// linear-attention layer.
    pub state_bytes: u64,
}

/// How a model's KV cache is laid out as stored objects: its sizes, the
/// tensor-parallel degree, and where a hybrid model's recurrent state goes.
/// The chunk length is not part of it; it is a property of the request trace.
///
/// # Tensor parallelism
///
/// Each of the `tp` ranks stores its own object per chunk. A rank's share of
/// the KV follows vLLM v0.31 (db9527a), which splits KV heads across ranks
/// and replicates them once `tp` reaches the head count
/// (`vllm/model_executor/layers/linear.py:1053-1058`, QKVParallelLinear;
/// `vllm/config/model.py:1625-1628`, `get_num_kv_heads`): with `h` KV heads a
/// rank holds `1/min(tp, h)` of the KV. vLLM requires `h % tp == 0` when
/// `tp < h` and `tp % h == 0` otherwise; other values are an error here too.
/// Without a head count (`--kv-bytes-per-token`) the share is `1/tp`.
///
/// The recurrent state is split by linear-attention value heads, and vLLM
/// requires `tp` to divide their count (`divide(num_v_heads, tp_world_size)`,
/// `vllm/model_executor/layers/mamba/mamba_utils.py:295-299`), so a rank
/// holds `1/tp` of the state and a `tp` that does not divide the count is an
/// error. Qwen3.8-27B: 48 value heads, 6 per rank at `tp` 8.
///
/// vLLM also requires `tp` to divide `num_attention_heads`
/// (`vllm/model_executor/layers/linear.py:1052`) and the linear-attention
/// convolution width (`mamba_utils.py:289-293`); both are checked when the
/// config gives them.
///
/// Per-rank sizes must be whole bytes: a KV size per token or a state size
/// that the divisor does not divide is an error rather than rounded. MLA
/// models are stored by the first rank only, at full size.
///
/// Build one with [`Geometry::new`] and assign the fields to change.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Geometry {
    pub sizes: ModelSizes,
    /// Model id recorded in the metadata, e.g. `Qwen/Qwen3-8B`.
    pub model_name: Option<String>,
    /// Hugging Face revision the config was fetched at, for the metadata.
    pub model_revision: Option<String>,
    /// SHA-256 (hex) of the config.json the sizes came from, for the metadata.
    pub model_config_sha256: Option<String>,
    /// Tensor-parallel degree, 1 to [`MAX_TP`].
    pub tp: u64,
    pub state_mode: StateMode,
    pub state_layout: StateLayout,
    /// vLLM's `max_num_batched_tokens`: the most tokens one scheduler step
    /// computes, which decides where [`StateMode::Steps`] puts snapshots.
    /// Unused without recurrent state.
    ///
    /// `None` (the default) is `2 × block - 1` with `block` the vLLM block
    /// size ([`HybridLayout::block_tokens`]; 1,087 for Qwen3-Next-80B at
    /// TP 1), the value LMCache v0.5.5 recommends in its recipes for
    /// Qwen3.5, 3.6 and 3.8 (`docs/source/recipes/qwen3_5.rst:92-104`) and
    /// Kimi-Linear (`kimi_linear.rst:71-73`). Each step then advances one
    /// block, so every block boundary gets a snapshot, as it does with any
    /// budget from `block` to `2 × block - 1`. A deployment that sets no
    /// budget runs with vLLM v0.31's server default, which is the value to
    /// set for it: for the OpenAI-compatible server, 16,384 on a GPU of
    /// at least 160 GiB, 8,192 on one of at least 70 GiB that is not an
    /// A100, and 2,048 otherwise (`vllm/engine/arg_utils.py:2858-2887`).
    /// [`ObjectMapper::max_num_batched_tokens`](crate::ObjectMapper::max_num_batched_tokens)
    /// gives the value used.
    pub max_num_batched_tokens: Option<u64>,
}

/// Largest tensor-parallel degree: the rank must fit the 12 bits it has in an
/// object id ([`obj_id`](crate::obj_id)).
pub const MAX_TP: u64 = 1 << crate::objects::RANK_BITS;

impl Geometry {
    /// Geometry with the defaults: TP 1 and, for a model with recurrent
    /// state, [`StateMode::Steps`], [`StateLayout::Separate`] and a step
    /// budget of `2 × block - 1`
    /// ([`max_num_batched_tokens`](Self::max_num_batched_tokens) `None`). A model without recurrent state gets
    /// [`StateMode::PerRequest`] and [`StateLayout::Combined`], which have no
    /// effect on its objects and are what its
    /// `kvtrace.tiers.geometry.state_mode` and `state_layout` record.
    pub fn new(sizes: ModelSizes) -> Self {
        let (state_mode, state_layout) = if sizes.state_bytes_per_sequence > 0 {
            (StateMode::Steps, StateLayout::Separate)
        } else {
            (StateMode::PerRequest, StateLayout::Combined)
        };
        Self {
            sizes,
            model_name: None,
            model_revision: None,
            model_config_sha256: None,
            tp: 1,
            state_mode,
            state_layout,
            max_num_batched_tokens: None,
        }
    }

    /// The attention block size, in tokens, that vLLM v0.31 (db9527a) uses
    /// for this hybrid model at this TP degree with prefix caching on
    /// ("align" mode), or `None` for a model without recurrent state or
    /// without [`ModelSizes::hybrid_pages`]. LMCache requires its chunk
    /// size to be a multiple of it (`kv_layer_groups.py:749-754`).
    ///
    /// `vllm/platforms/interface.py:976-996`: vLLM raises the block size
    /// until one layer's attention page is at least one layer's recurrent
    /// (mamba) page. The comment in that branch says "Without prefix
    /// caching", but only `mamba_cache_mode` "all" takes the other branch
    /// (`964-974`), so align mode with prefix caching takes this one:
    ///
    /// * attention page per token = KV heads per rank (`max(1, kv_heads /
    ///   tp)`, `config/model.py` `get_num_kv_heads`) × 2 × head_dim × KV
    ///   dtype (`FullAttentionSpec` with `block_size = 1`);
    /// * mamba page = convolution state `(conv_dim / tp) × (kernel - 1)` in
    ///   the model dtype plus recurrent state `(value_heads / tp) ×
    ///   key_head_dim × value_head_dim` in the state dtype
    ///   (`mamba_utils.py:279-300`, `MambaSpec.page_size_bytes`);
    /// * block = `align × ceil(mamba_page / (align × attention_page_per_token))`,
    ///   where `align` is the attention backend's kernel block alignment
    ///   (`kernel_alignment`; 16 for FlashAttention's `MultipleOf(16)` and
    ///   vLLM's default 16-token block), and never below `kernel_alignment`.
    ///
    /// Backends with a larger kernel page (for example FlashAttention 4's
    /// head-dim-256 kernel on some GPUs) give a larger block.
    pub fn vllm_block_size(&self, kernel_alignment: u64) -> Option<u64> {
        if kernel_alignment == 0 {
            return None;
        }
        let (attn_per_token, mamba_page) = self.hybrid_pages()?;
        let per_block = kernel_alignment.checked_mul(attn_per_token)?;
        let blocks = mamba_page.div_ceil(per_block);
        Some(kernel_alignment.checked_mul(blocks)?.max(kernel_alignment))
    }

    /// One layer's attention bytes per token and one linear-attention
    /// layer's unpadded state page, both for one rank (see
    /// [`vllm_block_size`](Self::vllm_block_size)), or `None` without
    /// recurrent state or [`ModelSizes::hybrid_pages`].
    fn hybrid_pages(&self) -> Option<(u64, u64)> {
        let p = self.sizes.hybrid_pages?;
        if self.sizes.state_bytes_per_sequence == 0 || self.sizes.mla {
            return None;
        }
        let tp = self.tp.max(1);
        let attn_per_token = (p.kv_heads / tp)
            .max(1)
            .checked_mul(p.kv_head_bytes_per_token)?;
        let conv = (p.conv_dim / tp)
            .checked_mul(p.conv_state_tokens)?
            .checked_mul(p.conv_dtype_bytes)?;
        let recurrent = (p.value_heads / tp).checked_mul(p.recurrent_bytes_per_value_head)?;
        Some((attn_per_token, conv.checked_add(recurrent)?))
    }

    /// LMCache v0.5.5's object layout for this hybrid model with chunks of
    /// `chunk_tokens`, or `None` for a model without recurrent state. Read
    /// from the source of LMCache v0.5.5 (05a013b) and vLLM v0.31.0
    /// (db9527a) with LMCache's multiprocess connector; not checked against
    /// a running LMCache.
    ///
    /// From a config ([`ModelSizes::hybrid_pages`]):
    ///
    /// * The block size is [`vllm_block_size`](Self::vllm_block_size) with
    ///   [`VLLM_KERNEL_ALIGNMENT`]. LMCache refuses a chunk that is not a
    ///   whole number of blocks (`lmcache/v1/kv_layer_groups.py:749-754`),
    ///   and so does this function.
    /// * vLLM registers each linear-attention layer as an int8 tensor of one
    ///   row per block, the layer's unpadded convolution and recurrent state
    ///   for one rank (`vllm/v1/kv_cache_interface.py:295-311`,
    ///   `MambaSpec.state_content_size_bytes` at `1058-1062`; the buffer is
    ///   int8, `vllm/v1/worker/utils.py:427`, and a spec without a `dtype`
    ///   is not re-viewed, `kv_cache_interface.py:402`); the rows are
    ///   `page` bytes apart, where `page` is the attention page, block ×
    ///   one layer's attention bytes per token (`vllm/platforms/interface.py:998-1009`).
    /// * LMCache re-views a row as `block` tokens of `head` bytes, `head` =
    ///   `ceil(row / block)` rounded up to 16 bytes (to 8, 4 or 2 when 16
    ///   would pass `page`), and fails when none fits
    ///   (`lmcache/integration/vllm/kv_cache_group_edits.py:376-458`,
    ///   `_MambaUnifiedViewEdit`). The row stride is assumed to be a
    ///   multiple of 16 bytes, which holds when it is a whole number of
    ///   pages.
    /// * A linear-attention layer is a sliding window of one block
    ///   (`lmcache/integration/vllm/kv_cache_groups.py:104-107`), so a chunk
    ///   of any number of blocks holds one page per layer, its last block's
    ///   (`kv_layer_groups.py:557-568`, `578-600`; `get_slots_per_chunk_in_sw`
    ///   sizes the object in `lmcache/v1/platform/cuda/cache_context.py:286-297`;
    ///   `downsample_and_stage_block_ids` keeps the last block,
    ///   `lmcache/v1/multiprocess/modules/lmcache_driven_transfer.py:177-251`).
    ///
    /// So one rank stores `linear layers × block × head` bytes of recurrent
    /// pages per chunk object ([`HybridLayout::state_bytes`]).
    ///
    /// With explicit sizes ([`ModelSizes::explicit`]) there is no block
    /// size: any chunk length is accepted and counts as one block, and a
    /// rank stores its [`Sharding::state`] (`state_bytes_per_sequence / tp`)
    /// per chunk, with no rounding and no convolution state.
    ///
    /// Errors: the chunk is not a whole number of blocks; the model is MLA
    /// ([`ModelSizes::mla`]); the sizes give linear-attention layers without
    /// [`ModelSizes::hybrid_pages`]; a size overflows `u64`.
    pub fn hybrid_layout(&self, chunk_tokens: u64) -> Result<Option<HybridLayout>, Error> {
        let sharding = self.sharding()?;
        if sharding.state == 0 {
            return Ok(None);
        }
        if self.sizes.mla {
            return Err(Error::InvalidFormat(
                "kvtrace: an MLA model with recurrent state cannot be sized".into(),
            ));
        }
        let Some((attn_per_token, row)) = self.hybrid_pages() else {
            if self.sizes.linear_attention_layers.is_some_and(|n| n > 0) {
                return Err(Error::InvalidFormat(
                    "kvtrace: linear-attention layers from a config without the page sizes \
                     (ModelSizes::hybrid_pages) to find vLLM's block size"
                        .into(),
                ));
            }
            return Ok(Some(HybridLayout {
                block_tokens: chunk_tokens,
                state_bytes: sharding.state,
            }));
        };
        let block = self
            .vllm_block_size(VLLM_KERNEL_ALIGNMENT)
            .ok_or_else(overflow)?;
        if chunk_tokens == 0 || !chunk_tokens.is_multiple_of(block) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: chunk_tokens {chunk_tokens} is not a multiple of {block}, the block \
                 size vLLM uses for this hybrid model at tp {} with prefix caching \
                 ({VLLM_KERNEL_ALIGNMENT}-token kernel alignment); LMCache requires the chunk \
                 size to be a multiple of it, so the smallest valid chunk is {block} tokens",
                self.tp
            )));
        }
        let page = block.checked_mul(attn_per_token).ok_or_else(overflow)?;
        let base = row.div_ceil(block);
        let head = [16u64, 8, 4, 2]
            .into_iter()
            .map(|align| base.div_ceil(align) * align)
            .find(|&h| h.checked_mul(block).is_some_and(|b| b <= page))
            .ok_or_else(|| {
                Error::InvalidFormat(format!(
                    "kvtrace: a {row}-byte linear-attention state row does not tile into \
                     {block} aligned tokens within the {page}-byte page"
                ))
            })?;
        let layers = self.sizes.linear_attention_layers.ok_or_else(|| {
            Error::InvalidFormat("kvtrace: hybrid pages without a layer count".into())
        })?;
        let state_bytes = product(&[layers, block, head])?;
        Ok(Some(HybridLayout {
            block_tokens: block,
            state_bytes,
        }))
    }

    /// Objects per chunk and the per-rank sizes; see [the type
    /// docs](Self#tensor-parallelism).
    pub fn sharding(&self) -> Result<Sharding, Error> {
        if self.tp == 0 || self.tp > MAX_TP {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: tp ({}) must be between 1 and {MAX_TP}",
                self.tp
            )));
        }
        let tp = self.tp;
        let s = &self.sizes;
        let tp_err = |msg: String| Error::InvalidFormat(format!("kvtrace: tp {tp}: {msg}"));

        // Head counts vLLM requires tp to fit (see the type docs).
        let kv_div = match s.kv_heads {
            Some(0) => return Err(tp_err("num_key_value_heads is 0".into())),
            Some(h) if tp >= h && !tp.is_multiple_of(h) => {
                return Err(tp_err(format!("not a multiple of the {h} KV heads")))
            }
            Some(h) if tp < h && !h.is_multiple_of(tp) => {
                return Err(tp_err(format!("does not divide the {h} KV heads")))
            }
            Some(h) => tp.min(h),
            None => tp,
        };
        let state = s.state_bytes_per_sequence;
        if let Some(h) = s.state_heads.filter(|_| state > 0) {
            if !h.is_multiple_of(tp) {
                return Err(tp_err(format!(
                    "does not divide the {h} linear-attention value heads"
                )));
            }
        }
        // vLLM also splits the attention heads evenly
        // (`self.num_heads = divide(self.total_num_heads, tp_size)`,
        // vllm/model_executor/layers/linear.py:1052) and the linear-attention
        // convolution input (`divide(conv_dim, tp_world_size)`,
        // vllm/model_executor/layers/mamba/mamba_utils.py:289-293).
        if let Some(h) = s.attention_heads {
            if h == 0 || !h.is_multiple_of(tp) {
                return Err(tp_err(format!("does not divide the {h} attention heads")));
            }
        }
        if let Some(d) = s.state_conv_dim.filter(|_| state > 0) {
            if d == 0 || !d.is_multiple_of(tp) {
                return Err(tp_err(format!(
                    "does not divide the linear-attention convolution width {d}"
                )));
            }
        }

        if s.mla {
            // Only the first rank stores, and it stores the whole latent.
            return Ok(Sharding {
                ranks: 1,
                kv_div: 1,
                state_div: 1,
                kv_per_token: s.kv_bytes_per_token,
                state,
            });
        }
        let state_div = tp;
        if !s.kv_bytes_per_token.is_multiple_of(kv_div) {
            return Err(tp_err(format!(
                "{} KV bytes per token do not split evenly {kv_div} ways",
                s.kv_bytes_per_token
            )));
        }
        if !state.is_multiple_of(state_div) {
            return Err(tp_err(format!(
                "{state} state bytes do not split evenly {state_div} ways"
            )));
        }
        Ok(Sharding {
            ranks: tp,
            kv_div,
            state_div,
            kv_per_token: s.kv_bytes_per_token / kv_div,
            state: state / state_div,
        })
    }
}

/// How one chunk's bytes are spread over tensor-parallel ranks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sharding {
    /// Objects per chunk (one per storing rank).
    pub ranks: u64,
    /// Ways the KV is split: `min(tp, kv_heads)`, or `tp` without a head
    /// count; 1 for MLA.
    pub kv_div: u64,
    /// Ways the recurrent state is split: `tp`; 1 for MLA.
    pub state_div: u64,
    /// KV bytes per token held by one rank.
    pub kv_per_token: u64,
    /// Recurrent-state bytes per sequence held by one rank.
    pub state: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ObjectMapper;
    use serde_json::json;

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/models")
            .join(name)
    }

    #[test]
    fn sizes_dense_model_from_config() {
        // 36 layers x 8 KV heads x head_dim 128 x 2 (K, V) x 2 bytes (bf16).
        let s = ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap();
        assert_eq!(s.kv_bytes_per_token, 147_456);
        assert_eq!(s.state_bytes_per_sequence, 0);
        assert!(!s.mla);
        assert_eq!(s.full_attention_layers, Some(36));
        assert_eq!(s.linear_attention_layers, Some(0));
    }

    #[test]
    fn sizes_hybrid_model_from_config() {
        // text_config, layer_types: 16 full-attention and 48 linear layers.
        // KV: 16 x 4 KV heads x head_dim 256 x 2 x 2 bytes (dtype bf16).
        // State: 48 x 48 value heads x 128 x 128 x 4 bytes (mamba_ssm_dtype fp32).
        let s = ModelSizes::from_config_file(fixture("qwen3.8-27b.json"), None).unwrap();
        assert_eq!(s.kv_bytes_per_token, 65_536);
        assert_eq!(s.state_bytes_per_sequence, 150_994_944);
        assert_eq!(s.full_attention_layers, Some(16));
        assert_eq!(s.linear_attention_layers, Some(48));
    }

    #[test]
    fn sizes_kv_dtype_override() {
        let s = ModelSizes::from_config_file(fixture("qwen3-8b.json"), Some("fp8")).unwrap();
        assert_eq!(s.kv_bytes_per_token, 147_456 / 2);
        assert!(ModelSizes::from_config_file(fixture("qwen3-8b.json"), Some("int3")).is_err());
    }

    #[test]
    fn sizes_full_attention_interval_without_layer_types() {
        let c = json!({
            "num_hidden_layers": 48, "full_attention_interval": 4,
            "num_key_value_heads": 2, "head_dim": 256, "torch_dtype": "bfloat16",
            "linear_num_value_heads": 32, "linear_num_key_heads": 16, "linear_key_head_dim": 128,
            "linear_value_head_dim": 128, "mamba_ssm_dtype": "float32",
        });
        let s = ModelSizes::from_config(&c, None).unwrap();
        // 12 full layers x 2 x 256 x 2 x 2; 36 linear layers x 32 x 128 x 128 x 4
        // (mamba_ssm_dtype float32 overrides the bf16 model dtype).
        assert_eq!(s.kv_bytes_per_token, 24_576);
        assert_eq!(s.state_bytes_per_sequence, 75_497_472);
    }

    #[test]
    fn sizes_mla_and_head_dim_fallback() {
        let mla = json!({
            "num_hidden_layers": 61, "kv_lora_rank": 512, "qk_rope_head_dim": 64,
            "num_key_value_heads": 128, "head_dim": 192, "torch_dtype": "bfloat16",
        });
        let s = ModelSizes::from_config(&mla, None).unwrap();
        assert_eq!(s.kv_bytes_per_token, 61 * (512 + 64) * 2);
        assert!(s.mla);

        // No head_dim: hidden_size / num_attention_heads; float16; no dtype at all
        // falls back to bf16 (also 2 bytes).
        let dense = json!({
            "num_hidden_layers": 32, "hidden_size": 4096, "num_attention_heads": 32,
            "num_key_value_heads": 8,
        });
        let s = ModelSizes::from_config(&dense, None).unwrap();
        assert_eq!(s.kv_bytes_per_token, 32 * 8 * 128 * 2 * 2);
    }

    #[test]
    fn sizes_state_dtype_defaults_to_model_dtype() {
        // No mamba_ssm_dtype: the state uses the model dtype (bf16).
        // KV: 12 full layers x 2 KV heads x 256 x 2 x 2 bytes.
        // State: 36 linear layers x 32 value heads x 128 x 128 x 2 bytes.
        let s = ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), None).unwrap();
        assert_eq!(s.kv_bytes_per_token, 24_576);
        assert_eq!(s.state_bytes_per_sequence, 37_748_736);
        // --kv-dtype changes KV only, not the state.
        let s =
            ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), Some("fp8")).unwrap();
        assert_eq!(s.kv_bytes_per_token, 12_288);
        assert_eq!(s.state_bytes_per_sequence, 37_748_736);
    }

    fn config_err(c: Value) -> String {
        ModelSizes::from_config(&c, None).unwrap_err().to_string()
    }

    #[test]
    fn sizes_unsupported_layouts_are_errors() {
        let base = json!({
            "num_hidden_layers": 4, "num_key_value_heads": 8, "head_dim": 64,
            "torch_dtype": "bfloat16",
        });
        let with = |k: &str, v: Value| {
            let mut c = base.clone();
            c[k] = v;
            c
        };
        assert!(ModelSizes::from_config(&base, None).is_ok());

        let types = json!([
            "sliding_attention",
            "full_attention",
            "sliding_attention",
            "full_attention"
        ]);
        assert!(config_err(with("layer_types", types)).contains("\"sliding_attention\""));
        let short = json!(["full_attention", "full_attention"]);
        assert!(config_err(with("layer_types", short)).contains("2 entries"));
        assert!(config_err(with("sliding_window", json!(4096))).contains("sliding_window"));
        assert!(config_err(with("hybrid_override_pattern", json!("M-M*"))).contains("hybrid"));
        assert!(config_err(with("layers_block_type", json!(["mamba"]))).contains("hybrid"));

        // A sliding_window that is null or switched off is fine.
        assert!(ModelSizes::from_config(&with("sliding_window", Value::Null), None).is_ok());
        let mut off = with("sliding_window", json!(4096));
        off["use_sliding_window"] = json!(false);
        assert!(ModelSizes::from_config(&off, None).is_ok());
    }

    #[test]
    fn sizes_overflow_is_an_error() {
        let c = json!({
            "num_hidden_layers": 4, "num_key_value_heads": u64::MAX / 2, "head_dim": 64,
        });
        assert!(config_err(c).contains("overflow"));
        let c = json!({
            "num_hidden_layers": 8, "full_attention_interval": 2, "num_key_value_heads": 1,
            "head_dim": 1, "linear_num_key_heads": 1, "linear_num_value_heads": u64::MAX / 3,
            "linear_key_head_dim": 1, "linear_value_head_dim": 1,
        });
        assert!(config_err(c).contains("overflow"));
    }

    fn qwen3_8_27b(tp: u64) -> Geometry {
        let sizes = ModelSizes::from_config_file(fixture("qwen3.8-27b.json"), None).unwrap();
        let mut opts = Geometry::new(sizes);
        opts.tp = tp;
        opts
    }

    #[test]
    fn tp_above_kv_heads_replicates_kv() {
        // 4 KV heads, 48 linear value heads. At tp 8 each rank holds 1/4 of the
        // KV (heads replicated) and 1/8 of the state.
        let mut opts = qwen3_8_27b(8);
        let shard = opts.sharding().unwrap();
        assert_eq!((shard.ranks, shard.kv_div, shard.state_div), (8, 4, 8));
        assert_eq!(shard.kv_per_token, 16_384);
        assert_eq!(shard.state, 18_874_368);
        // A 400-token chunk is one block at tp 8 (see vllm_block_size_for_hybrids).
        // Every chunk object is 400 x 16,384 of KV plus the recurrent pages,
        // whether or not it holds a snapshot (lmcache_layout_by_hand), with
        // the combined layout.
        opts.state_layout = StateLayout::Combined;
        let mapper = ObjectMapper::new(&opts, 400).unwrap();
        let rows: Vec<(u64, u64)> = mapper
            .objects(&[1 << 8, 1 << 8 | 1, 2 << 8, 2 << 8 | 1])
            .unwrap()
            .map(|o| (o.obj_id, o.size))
            .collect();
        assert_eq!(rows.len(), 4 * 8);
        assert!(rows.iter().all(|&(_, size)| size == 6_553_600 + 19_353_600));

        // tp 2 is below the head count: plain 1/tp.
        let shard = qwen3_8_27b(2).sharding().unwrap();
        assert_eq!((shard.kv_div, shard.state_div), (2, 2));

        // Qwen3-8B (8 KV heads) at tp 16.
        let sizes = ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap();
        let mut opts = Geometry::new(sizes);
        opts.tp = 16;
        let shard = opts.sharding().unwrap();
        assert_eq!((shard.kv_div, shard.kv_per_token), (8, 147_456 / 8));
    }

    #[test]
    fn tp_that_does_not_split_evenly_is_an_error() {
        // 4 KV heads: 3 does not divide them, 6 is not a multiple of them.
        for tp in [3, 6] {
            let err = qwen3_8_27b(tp).sharding().err().unwrap().to_string();
            assert!(err.contains("KV heads"), "tp {tp}: {err}");
        }
        // 48 value heads: 32 is a multiple of the 4 KV heads but does not divide 48.
        let err = qwen3_8_27b(32).sharding().err().unwrap().to_string();
        assert!(err.contains("value heads"), "{err}");

        // Explicit sizes: per-rank bytes must be whole.
        let mut opts = Geometry::new(ModelSizes::explicit(10, 0));
        opts.tp = 4;
        assert!(opts
            .sharding()
            .err()
            .unwrap()
            .to_string()
            .contains("KV bytes"));
        let mut opts = Geometry::new(ModelSizes::explicit(10, 1001));
        opts.tp = 2;
        assert!(opts
            .sharding()
            .err()
            .unwrap()
            .to_string()
            .contains("state bytes"));
    }

    #[test]
    fn tp_must_divide_attention_heads_and_conv_width() {
        // Qwen3.8-27B: 24 attention heads. tp 16 and 48 fit the 4 KV heads and
        // the 48 value heads but not the attention heads.
        for tp in [16, 48] {
            let err = qwen3_8_27b(tp).sharding().err().unwrap().to_string();
            assert!(err.contains("24 attention heads"), "tp {tp}: {err}");
        }
        // Qwen3-8B: 32 attention heads; tp 64 fits the 8 KV heads by replication.
        let sizes = ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap();
        let mut opts = Geometry::new(sizes);
        opts.tp = 64;
        let err = opts.sharding().err().unwrap().to_string();
        assert!(err.contains("32 attention heads"), "{err}");

        // Convolution width 2 x 1 x 1 + 64 x 1 = 66, which tp 32 does not divide
        // although it divides every head count.
        let c = json!({
            "num_hidden_layers": 4, "full_attention_interval": 2,
            "num_attention_heads": 32, "num_key_value_heads": 32, "head_dim": 1,
            "linear_num_key_heads": 1, "linear_key_head_dim": 1,
            "linear_num_value_heads": 64, "linear_value_head_dim": 1,
        });
        let mut opts = Geometry::new(ModelSizes::from_config(&c, None).unwrap());
        opts.tp = 32;
        let err = opts.sharding().err().unwrap().to_string();
        assert!(err.contains("convolution width 66"), "{err}");
        opts.tp = 2;
        assert!(opts.sharding().is_ok());
    }

    /// DeepSeek-V3's config.json as published (deepseek-ai/DeepSeek-V3, main):
    /// MLA with a 512-wide latent and 64-wide rope key over 61 layers.
    #[test]
    fn sizes_deepseek_v3_mla() {
        let s = ModelSizes::from_config_file(fixture("deepseek-v3.json"), None).unwrap();
        assert!(s.mla);
        assert_eq!(s.kv_bytes_per_token, 61 * (512 + 64) * 2);
        assert_eq!(s.state_bytes_per_sequence, 0);
        assert_eq!(s.kv_heads, None);
        assert_eq!(s.attention_heads, Some(128));
        // tp 8: first rank only, full latent.
        let mut g = Geometry::new(s);
        g.tp = 8;
        let shard = g.sharding().unwrap();
        assert_eq!((shard.ranks, shard.kv_per_token), (1, 70_272));
        // tp must still divide the 128 attention heads.
        g.tp = 3;
        let err = g.sharding().unwrap_err().to_string();
        assert!(err.contains("128 attention heads"), "{err}");
    }

    /// vLLM's align-mode block size, worked by hand from the fixtures with
    /// a 16-token kernel alignment:
    ///
    /// Qwen3-Next-80B (2 KV heads, head_dim 256, bf16; 16 key and 32 value
    /// heads of 128, conv kernel 4, bf16 state):
    /// * tp 1: attention 2 × 2 × 256 × 2 = 2,048 B/token; conv (2·16·128 +
    ///   32·128 = 8,192) × 3 × 2 = 49,152; recurrent 32 × 128 × 128 × 2 =
    ///   1,048,576; page 1,097,728; ceil(1,097,728 / (16 × 2,048)) = 34
    ///   → 544 tokens.
    /// * tp 4: attention max(1, 2/4) = 1 head → 1,024 B/token; conv 2,048 ×
    ///   3 × 2 = 12,288; recurrent 8 × 32,768 = 262,144; page 274,432;
    ///   ceil(274,432 / 16,384) = 17 → 272 tokens.
    ///
    /// Qwen3.8-27B (4 KV heads, head_dim 256, bf16; 16 key and 48 value
    /// heads of 128, fp32 state):
    /// * tp 8: attention 1 head → 1,024 B/token; conv (4,096 + 6,144) / 8 ×
    ///   3 × 2 = 7,680; recurrent 6 × 128 × 128 × 4 = 393,216; page 400,896;
    ///   ceil(400,896 / 16,384) = 25 → 400 tokens.
    /// * tp 1: attention 4,096 B/token; conv 61,440; recurrent 3,145,728;
    ///   page 3,207,168; ceil(3,207,168 / 65,536) = 49 → 784 tokens.
    #[test]
    fn vllm_block_size_for_hybrids() {
        let next = ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), None).unwrap();
        let p = next.hybrid_pages.unwrap();
        assert_eq!(
            (p.kv_head_bytes_per_token, p.conv_dim, p.conv_state_tokens),
            (1_024, 8_192, 3)
        );
        let mut g = Geometry::new(next);
        assert_eq!(g.vllm_block_size(16), Some(544));
        g.tp = 4;
        assert_eq!(g.vllm_block_size(16), Some(272));

        let mut g = qwen3_8_27b(8);
        assert_eq!(g.vllm_block_size(16), Some(400));
        g.tp = 1;
        assert_eq!(g.vllm_block_size(16), Some(784));

        // Dense, MLA and explicit sizes have no hybrid block size.
        let dense =
            Geometry::new(ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap());
        assert_eq!(dense.vllm_block_size(16), None);
        let ds =
            Geometry::new(ModelSizes::from_config_file(fixture("deepseek-v3.json"), None).unwrap());
        assert_eq!(ds.vllm_block_size(16), None);
        assert_eq!(
            Geometry::new(ModelSizes::explicit(10, 1000)).vllm_block_size(16),
            None
        );
    }

    /// LMCache's chunk object for hybrid models, worked by hand from the
    /// source ([`Geometry::hybrid_layout`]); block sizes and state rows as in
    /// vllm_block_size_for_hybrids.
    ///
    /// Qwen3-Next-80B, tp 1, 544-token chunk (one block):
    /// * KV: 544 tokens x 24,576 B/token (12 layers x 2 heads x 256 x 2 x 2)
    ///   = 13,369,344.
    /// * Row of one linear layer: conv 49,152 + recurrent 1,048,576 =
    ///   1,097,728 bytes; head = ceil(1,097,728 / 544) = 2,018, rounded up
    ///   to 16 = 2,032; 2,032 x 544 = 1,105,408 <= the page 544 x 2,048 =
    ///   1,114,112. 36 linear layers: 39,794,688.
    /// * Object: 53,164,032. At 1,088 tokens (two blocks) the KV doubles to
    ///   26,738,688 and the recurrent pages stay 39,794,688.
    ///
    /// Qwen3-Next-80B, tp 4, 272-token chunk: KV 272 x 12,288 (24,576 / 2,
    /// the 2 KV heads replicated) = 3,342,336; row 12,288 + 262,144 =
    /// 274,432, head ceil(274,432 / 272) = 1,009 -> 1,024, and 1,024 x 272 =
    /// 278,528 is exactly the page 272 x 1,024; 36 layers 10,027,008;
    /// object 13,369,344 per rank.
    ///
    /// Qwen3.8-27B, tp 8, 400-token chunk: KV 400 x 16,384 = 6,553,600; row
    /// 7,680 + 393,216 = 400,896, head ceil(400,896 / 400) = 1,003 -> 1,008,
    /// 1,008 x 400 = 403,200 <= 409,600; 48 layers 19,353,600; object
    /// 25,907,200 per rank.
    #[test]
    fn lmcache_layout_by_hand() {
        let next = || {
            Geometry::new(
                ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), None).unwrap(),
            )
        };
        let layout = |g: &Geometry, chunk| g.hybrid_layout(chunk).unwrap().unwrap();
        // The combined object: KV and recurrent pages.
        let object = |g: &Geometry, chunk| {
            let mut g = g.clone();
            g.state_layout = StateLayout::Combined;
            let m = ObjectMapper::new(&g, chunk).unwrap();
            let sizes: Vec<u64> = m.objects(&[1, 2, 3]).unwrap().map(|o| o.size).collect();
            assert!(sizes.iter().all(|&s| s == sizes[0]), "{sizes:?}");
            sizes[0]
        };

        let g = next();
        assert_eq!(
            layout(&g, 544),
            HybridLayout {
                block_tokens: 544,
                state_bytes: 39_794_688
            }
        );
        assert_eq!(object(&g, 544), 53_164_032);
        assert_eq!(layout(&g, 1088).state_bytes, 39_794_688);
        assert_eq!(object(&g, 1088), 26_738_688 + 39_794_688);

        let mut g = next();
        g.tp = 4;
        assert_eq!(layout(&g, 272).state_bytes, 10_027_008);
        assert_eq!(object(&g, 272), 13_369_344);

        let g = qwen3_8_27b(8);
        assert_eq!(layout(&g, 400).state_bytes, 19_353_600);
        assert_eq!(object(&g, 400), 25_907_200);

        // Without recurrent state there is no hybrid layout.
        let dense =
            Geometry::new(ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap());
        assert_eq!(dense.hybrid_layout(256).unwrap(), None);
    }

    /// LMCache refuses a chunk that is not a whole number of blocks, and so
    /// does kvtrace when the config gives a block size.
    #[test]
    fn hybrid_chunk_must_be_whole_blocks() {
        let g = Geometry::new(
            ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), None).unwrap(),
        );
        for chunk in [256, 512, 800] {
            let err = ObjectMapper::new(&g, chunk).unwrap_err().to_string();
            assert!(err.contains("not a multiple of 544"), "{chunk}: {err}");
            assert!(err.contains("smallest valid chunk is 544"), "{err}");
        }
        assert!(ObjectMapper::new(&g, 544 * 3).is_ok());
        // Explicit sizes have no block size: a chunk is one block.
        let g = Geometry::new(ModelSizes::explicit(10, 1000));
        assert!(ObjectMapper::new(&g, 7).is_ok());
    }

    /// LMCache rounds a row's per-token width up to 16 bytes, or to 8, 4 or
    /// 2 when 16 would pass the page (`kv_cache_group_edits.py:437-444`).
    #[test]
    fn state_row_width_falls_back_below_16_bytes() {
        let c = json!({
            "num_hidden_layers": 2, "full_attention_interval": 2,
            "num_attention_heads": 1, "num_key_value_heads": 1, "head_dim": 1,
            "linear_num_key_heads": 1, "linear_key_head_dim": 1,
            "linear_num_value_heads": 1, "linear_value_head_dim": 1,
            "linear_conv_kernel_dim": 4, "torch_dtype": "bfloat16",
        });
        let g = Geometry::new(ModelSizes::from_config(&c, None).unwrap());
        // Row: conv (2 + 1) x 3 x 2 = 18, recurrent 1 x 1 x 2 = 2; 20 bytes.
        // Attention 4 B/token; block 16 x ceil(20 / 64) = 16; page 64.
        // head = ceil(20 / 16) = 2: 16 rounds to 16 x 16 = 256 > 64, 8 to
        // 128 > 64, 4 to 64 <= 64.
        assert_eq!(g.vllm_block_size(16), Some(16));
        assert_eq!(g.hybrid_layout(16).unwrap().unwrap().state_bytes, 64);
    }

    #[test]
    fn tp_range_is_validated() {
        let mut g = Geometry::new(ModelSizes::explicit(4096, 0));
        g.tp = 0;
        assert!(g.sharding().is_err());
        g.tp = MAX_TP;
        assert!(g.sharding().is_ok());
        g.tp = MAX_TP * 2;
        assert!(g.sharding().is_err());
    }

    /// Hybrid models default to the separate layout and a step budget of
    /// `2 × block - 1`; models without recurrent state keep the combined layout.
    #[test]
    fn defaults_follow_the_model() {
        let g = Geometry::new(
            ModelSizes::from_config_file(fixture("qwen3-next-80b-a3b.json"), None).unwrap(),
        );
        assert_eq!(
            (g.state_mode, g.state_layout, g.max_num_batched_tokens),
            (StateMode::Steps, StateLayout::Separate, None)
        );
        let g =
            Geometry::new(ModelSizes::from_config_file(fixture("qwen3-8b.json"), None).unwrap());
        assert_eq!(
            (g.state_mode, g.state_layout),
            (StateMode::PerRequest, StateLayout::Combined)
        );
    }

    /// MLA attention with linear-attention layers cannot be sized: there is
    /// no per-head attention page to find vLLM's block size from.
    #[test]
    fn mla_with_linear_attention_is_an_error() {
        let c = json!({
            "num_hidden_layers": 4, "full_attention_interval": 2,
            "kv_lora_rank": 512, "qk_rope_head_dim": 64,
            "num_attention_heads": 8, "num_key_value_heads": 8, "head_dim": 64,
            "linear_num_key_heads": 1, "linear_key_head_dim": 1,
            "linear_num_value_heads": 8, "linear_value_head_dim": 1,
        });
        let err = config_err(c);
        assert!(
            err.contains("kv_lora_rank (MLA) with 2 linear-attention"),
            "{err}"
        );

        // The same through hand-built sizes.
        let mut sizes = ModelSizes::explicit(10, 1000);
        sizes.mla = true;
        let err = ObjectMapper::new(&Geometry::new(sizes), 7)
            .unwrap_err()
            .to_string();
        assert!(err.contains("MLA model with recurrent state"), "{err}");
        let mut sizes = ModelSizes::explicit(10, 1000);
        sizes.linear_attention_layers = Some(2);
        let err = ObjectMapper::new(&Geometry::new(sizes), 7)
            .unwrap_err()
            .to_string();
        assert!(err.contains("without the page sizes"), "{err}");
    }
}
