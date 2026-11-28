"""
ONNX Export Script for Attention Decision Models
=================================================

Exports the attention decision model to ONNX format for deployment.
Can be run standalone or imported as a module.
"""

from __future__ import annotations
import argparse
import os
import sys
from pathlib import Path

import torch

# Add the project root to path
sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from trading_system.models import (
    create_attention_decision_model,
    create_feature_extractor,
    AttentionDecisionConfig,
)


def export_model(
    output_path: str,
    sequence_length: int = 64,
    d_model: int = 64,
    n_heads: int = 4,
    n_encoder_layers: int = 2,
    device: str = "cpu",
):
    """
    Export the attention decision model to ONNX.
    
    Args:
        output_path: Path to save the ONNX model
        sequence_length: Input sequence length
        d_model: Model dimension
        n_heads: Number of attention heads
        n_encoder_layers: Number of encoder layers
        device: Device to run export on
    """
    print(f"Creating attention decision model...")
    print(f"  sequence_length: {sequence_length}")
    print(f"  d_model: {d_model}")
    print(f"  n_heads: {n_heads}")
    print(f"  n_encoder_layers: {n_encoder_layers}")
    
    # Create model
    model = create_attention_decision_model(
        sequence_length=sequence_length,
        d_model=d_model,
        n_heads=n_heads,
        n_encoder_layers=n_encoder_layers,
    )
    
    model.to(device)
    model.eval()
    
    # Create sample input
    sample_input = torch.randn(1, sequence_length, 6, device=device)
    
    # Test forward pass
    print("Testing forward pass...")
    with torch.no_grad():
        output = model(sample_input)
        print(f"  Logits shape: {output['logits'].shape}")
        print(f"  Confidence shape: {output['confidence'].shape}")
        print(f"  Predictions: {output['predictions']}")
    
    # Export to ONNX
    print(f"Exporting to ONNX: {output_path}")
    
    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    with torch.no_grad():
        torch.onnx.export(
            model,
            sample_input,
            output_path,
            export_params=True,
            opset_version=17,
            do_constant_folding=True,
            input_names=['input'],
            output_names=['logits', 'confidence'],
            dynamic_axes={
                'input': {0: 'batch', 1: 'sequence'},
                'logits': {0: 'batch'},
                'confidence': {0: 'batch'},
            },
        )
    
    # Verify the exported model
    print("Verifying ONNX model...")
    import onnx
    onnx_model = onnx.load(output_path)
    onnx.checker.check_model(onnx_model)
    print("ONNX model verified successfully!")
    
    # Test with onnxruntime if available
    try:
        import onnxruntime as ort
        session = ort.InferenceSession(output_path)
        input_name = session.get_inputs()[0].name
        ort_inputs = {input_name: sample_input.cpu().numpy()}
        ort_outputs = session.run(None, ort_inputs)
        print(f"ONNX Runtime test successful!")
        print(f"  Output shapes: {[o.shape for o in ort_outputs]}")
    except ImportError:
        print("onnxruntime not available, skipping runtime test")
    
    print(f"\nModel exported successfully to: {output_path}")
    print(f"Model size: {os.path.getsize(output_path) / 1024 / 1024:.2f} MB")


def export_feature_extractor(
    output_path: str,
    sequence_length: int = 64,
    feature_dim: int = 5,
):
    """
    Export a feature extraction pipeline as ONNX (if needed).
    
    Note: Feature extraction is typically done in Python/numpy for
    preprocessing, so this is mainly for reference.
    """
    print("Feature extraction is done in Python (numpy) for preprocessing.")
    print("The ONNX model expects pre-normalized features as input.")


def main():
    parser = argparse.ArgumentParser(description="Export attention decision model to ONNX")
    parser.add_argument(
        "--output", "-o",
        default="models/attention_decision.onnx",
        help="Output path for ONNX model"
    )
    parser.add_argument(
        "--sequence-length", "-s",
        type=int,
        default=64,
        help="Input sequence length"
    )
    parser.add_argument(
        "--d-model", "-d",
        type=int,
        default=64,
        help="Model dimension"
    )
    parser.add_argument(
        "--n-heads", "-n",
        type=int,
        default=4,
        help="Number of attention heads"
    )
    parser.add_argument(
        "--n-layers", "-l",
        type=int,
        default=2,
        help="Number of encoder layers"
    )
    parser.add_argument(
        "--device",
        default="cpu",
        choices=["cpu", "cuda"],
        help="Device to run export on"
    )
    
    args = parser.parse_args()
    
    # Resolve output path relative to project root
    project_root = Path(__file__).resolve().parents[3]
    output_path = project_root / args.output
    
    export_model(
        output_path=str(output_path),
        sequence_length=args.sequence_length,
        d_model=args.d_model,
        n_heads=args.n_heads,
        n_encoder_layers=args.n_layers,
        device=args.device,
    )


if __name__ == "__main__":
    main()