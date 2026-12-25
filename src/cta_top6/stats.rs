//! Rolling statistics with pandas semantics and the small dense linear algebra
//! needed by the Top6 factors.

fn finite_or_nan(value: f64) -> f64 {
    if value.is_finite() {
        value
    } else {
        f64::NAN
    }
}

/// `Series.rolling(window, min_periods).mean()`.
pub fn rolling_mean(x: &[f64], window: usize, min_periods: usize) -> Vec<f64> {
    let (mut sum, mut add_c, mut sub_c) = (0.0, 0.0, 0.0);
    let (mut count, mut negatives, mut same, mut previous) = (0usize, 0usize, 0usize, f64::NAN);
    let mut out = Vec::with_capacity(x.len());
    for i in 0..x.len() {
        if i >= window {
            let old = finite_or_nan(x[i - window]);
            if !old.is_nan() {
                count -= 1;
                let y = -old - sub_c;
                let t = sum + y;
                sub_c = t - sum - y;
                sum = t;
                negatives -= usize::from(old.is_sign_negative());
            }
        }
        let value = finite_or_nan(x[i]);
        if !value.is_nan() {
            count += 1;
            let y = value - add_c;
            let t = sum + y;
            add_c = t - sum - y;
            sum = t;
            negatives += usize::from(value.is_sign_negative());
            same = if value == previous { same + 1 } else { 1 };
            previous = value;
        }
        out.push(if count < min_periods.max(1) {
            f64::NAN
        } else if same >= count {
            previous
        } else {
            let mean = sum / count as f64;
            if (negatives == 0 && mean < 0.0) || (negatives == count && mean > 0.0) {
                0.0
            } else {
                mean
            }
        });
    }
    out
}

/// `Series.rolling(window, min_periods).std(ddof=1)`.
pub fn rolling_std(x: &[f64], window: usize, min_periods: usize) -> Vec<f64> {
    let (mut mean, mut ssq, mut add_c, mut sub_c) = (0.0, 0.0, 0.0, 0.0);
    let (mut count, mut same, mut previous) = (0usize, 0usize, f64::NAN);
    let mut out = Vec::with_capacity(x.len());
    for i in 0..x.len() {
        if i >= window {
            let old = finite_or_nan(x[i - window]);
            if !old.is_nan() {
                count -= 1;
                if count > 0 {
                    let prior = mean - sub_c;
                    let y = old - sub_c;
                    let t = y - mean;
                    sub_c = t + mean - y;
                    mean -= t / count as f64;
                    ssq -= (old - prior) * (old - mean);
                } else {
                    (mean, ssq) = (0.0, 0.0);
                }
            }
        }
        let value = finite_or_nan(x[i]);
        if !value.is_nan() {
            count += 1;
            same = if value == previous { same + 1 } else { 1 };
            previous = value;
            let prior = mean - add_c;
            let y = value - add_c;
            let t = y - mean;
            add_c = t + mean - y;
            mean += t / count as f64;
            ssq += (value - prior) * (value - mean);
        }
        out.push(if count < min_periods.max(2) {
            f64::NAN
        } else if same >= count {
            0.0
        } else {
            (ssq / (count - 1) as f64).max(0.0).sqrt()
        });
    }
    out
}

/// `Series.ewm(halflife, adjust=True, min_periods=1, ignore_na=False).mean()`.
pub fn ewm_mean(x: &[f64], halflife: f64) -> Vec<f64> {
    let decay = (-std::f64::consts::LN_2 / halflife).exp();
    let (mut mean, mut weight) = (f64::NAN, 1.0);
    x.iter()
        .map(|&value| {
            if mean.is_nan() {
                mean = value;
            } else {
                weight *= decay;
                if !value.is_nan() {
                    if mean != value {
                        mean = (weight * mean + value) / (weight + 1.0);
                    }
                    weight += 1.0;
                }
            }
            mean
        })
        .collect()
}

/// The specification's `zscore(..., fill0=True)`.
pub fn zscore_fill0(x: &[f64], window: usize) -> Vec<f64> {
    let min_periods = (window / 4).max(8);
    let mean = rolling_mean(x, window, min_periods);
    let std = rolling_std(x, window, min_periods);
    (0..x.len())
        .map(|i| {
            let z = (x[i] - mean[i]) / std[i];
            if std[i] > 1e-12 && !z.is_nan() {
                z.clamp(-3.0, 3.0)
            } else {
                0.0
            }
        })
        .collect()
}

/// Rolling percentile of `x` and of `-x`; ties take the upper bound.
pub fn rolling_percentiles(x: &[f64], window: usize, min_periods: usize) -> Vec<(f64, f64)> {
    let mut sorted: Vec<f64> = x.iter().copied().filter(|v| v.is_finite()).collect();
    sorted.sort_by(f64::total_cmp);
    sorted.dedup_by(|a, b| a == b);
    let rank = |v: f64| {
        if v.is_finite() {
            sorted.partition_point(|s| *s < v) + 1
        } else {
            0
        }
    };
    let ranks: Vec<usize> = x.iter().map(|v| rank(*v)).collect();
    let mut tree = vec![0i32; sorted.len() + 1];
    let add = |tree: &mut [i32], mut i: usize, delta: i32| {
        while i < tree.len() {
            tree[i] += delta;
            i += 1 << i.trailing_zeros();
        }
    };
    let prefix = |tree: &[i32], mut i: usize| {
        let mut sum = 0;
        while i > 0 {
            sum += tree[i];
            i &= i - 1;
        }
        f64::from(sum)
    };
    let mut count = 0usize;
    (0..x.len())
        .map(|i| {
            if ranks[i] > 0 {
                add(&mut tree, ranks[i], 1);
                count += 1;
            }
            if i >= window && ranks[i - window] > 0 {
                add(&mut tree, ranks[i - window], -1);
                count -= 1;
            }
            if ranks[i] == 0 || count < min_periods {
                return (f64::NAN, f64::NAN);
            }
            let n = count as f64;
            (
                prefix(&tree, ranks[i]) / n,
                (n - prefix(&tree, ranks[i] - 1)) / n,
            )
        })
        .collect()
}

/// `np.nanquantile` with linear interpolation.
pub fn quantile(values: &[f64], q: f64) -> f64 {
    let mut v: Vec<f64> = values.iter().copied().filter(|v| !v.is_nan()).collect();
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(f64::total_cmp);
    let position = q * (v.len() - 1) as f64;
    let low = position.floor() as usize;
    let high = (low + 1).min(v.len() - 1);
    v[low] + (v[high] - v[low]) * (position - low as f64)
}

pub type Matrix = Vec<Vec<f64>>;

fn multiply(a: &Matrix, b: &Matrix) -> Matrix {
    a.iter()
        .map(|row| {
            (0..b[0].len())
                .map(|j| row.iter().zip(b).map(|(x, r)| x * r[j]).sum())
                .collect()
        })
        .collect()
}

/// Eigenvalues (unsorted) and column eigenvectors of a symmetric matrix (Jacobi).
pub fn eigen_symmetric(mut a: Matrix) -> (Vec<f64>, Matrix) {
    let n = a.len();
    let mut vectors: Matrix = (0..n)
        .map(|i| (0..n).map(|j| f64::from(u8::from(i == j))).collect())
        .collect();
    for _ in 0..100 {
        let off: f64 = (0..n)
            .flat_map(|i| (0..i).map(move |j| (i, j)))
            .map(|(i, j)| a[i][j] * a[i][j])
            .sum();
        if off < 1e-30 {
            break;
        }
        for p in 0..n {
            for q in p + 1..n {
                if a[p][q] == 0.0 {
                    continue;
                }
                let theta = (a[q][q] - a[p][p]) / (2.0 * a[p][q]);
                let sign = if theta >= 0.0 { 1.0 } else { -1.0 };
                let t = sign / (theta.abs() + (theta * theta + 1.0).sqrt());
                let c = 1.0 / (t * t + 1.0).sqrt();
                let s = t * c;
                for row in a.iter_mut() {
                    let (x, y) = (row[p], row[q]);
                    (row[p], row[q]) = (c * x - s * y, s * x + c * y);
                }
                let (upper, lower) = a.split_at_mut(q);
                for (u, v) in upper[p].iter_mut().zip(lower[0].iter_mut()) {
                    (*u, *v) = (c * *u - s * *v, s * *u + c * *v);
                }
                for row in vectors.iter_mut() {
                    let (x, y) = (row[p], row[q]);
                    (row[p], row[q]) = (c * x - s * y, s * x + c * y);
                }
            }
        }
    }
    ((0..n).map(|i| a[i][i]).collect(), vectors)
}

fn inverse_sqrt(a: Matrix) -> Matrix {
    let (values, vectors) = eigen_symmetric(a);
    let n = values.len();
    (0..n)
        .map(|i| {
            (0..n)
                .map(|j| {
                    (0..n)
                        .map(|k| vectors[i][k] * vectors[j][k] / values[k].max(1e-6).sqrt())
                        .sum()
                })
                .collect()
        })
        .collect()
}

/// Per-column mean and ddof=1 standard deviation; degenerate columns use 1.
pub fn column_scale(rows: &[&[f64]]) -> Vec<(f64, f64)> {
    let n = rows.len() as f64;
    (0..rows[0].len())
        .map(|j| {
            let mean = rows.iter().map(|r| r[j]).sum::<f64>() / n;
            let var = rows.iter().map(|r| (r[j] - mean).powi(2)).sum::<f64>() / (n - 1.0);
            let std = var.sqrt();
            (mean, if std > 1e-8 { std } else { 1.0 })
        })
        .collect()
}

pub fn standardize(row: &[f64], scale: &[(f64, f64)]) -> Vec<f64> {
    row.iter()
        .zip(scale)
        .map(|(v, (mean, std))| ((v - mean) / std).clamp(-5.0, 5.0))
        .collect()
}

/// `a' b / (n - 1)`.
pub fn cross_product(a: &[Vec<f64>], b: &[Vec<f64>]) -> Matrix {
    let mut out = vec![vec![0.0; b[0].len()]; a[0].len()];
    for (x, y) in a.iter().zip(b) {
        for (target, xi) in out.iter_mut().zip(x) {
            for (t, yj) in target.iter_mut().zip(y) {
                *t += xi * yj;
            }
        }
    }
    let divisor = a.len().saturating_sub(1).max(1) as f64;
    out.iter_mut().flatten().for_each(|v| *v /= divisor);
    out
}

/// `0.95 * matrix + 0.05 * I`.
pub fn shrink(mut a: Matrix) -> Matrix {
    for (i, row) in a.iter_mut().enumerate() {
        row.iter_mut().for_each(|v| *v *= 0.95);
        row[i] += 0.05;
    }
    a
}

/// First canonical correlation and mutual information; NaN when under 30 rows.
pub fn canonical(a: &[Vec<f64>], b: &[Vec<f64>]) -> (f64, f64) {
    let rows: Vec<(&[f64], &[f64])> = a
        .iter()
        .zip(b)
        .filter(|(x, y)| x.iter().chain(y.iter()).all(|v| v.is_finite()))
        .map(|(x, y)| (x.as_slice(), y.as_slice()))
        .collect();
    if rows.len() < 30 {
        return (f64::NAN, f64::NAN);
    }
    let normalize = |rows: Vec<&[f64]>| -> Vec<Vec<f64>> {
        let scale = column_scale(&rows);
        rows.iter().map(|r| standardize(r, &scale)).collect()
    };
    let za = normalize(rows.iter().map(|r| r.0).collect());
    let zb = normalize(rows.iter().map(|r| r.1).collect());
    let left = inverse_sqrt(shrink(cross_product(&za, &za)));
    let right = inverse_sqrt(shrink(cross_product(&zb, &zb)));
    let m = multiply(&multiply(&left, &cross_product(&za, &zb)), &right);
    let transposed: Matrix = (0..m[0].len())
        .map(|j| m.iter().map(|r| r[j]).collect())
        .collect();
    let singular: Vec<f64> = eigen_symmetric(multiply(&transposed, &m))
        .0
        .iter()
        .map(|v| v.max(0.0).sqrt().min(0.9999))
        .collect();
    (
        singular.iter().copied().fold(0.0, f64::max),
        -singular
            .iter()
            .map(|s| (1.0 - s * s).max(1e-4).ln())
            .sum::<f64>(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len());
        for (a, e) in actual.iter().zip(expected) {
            assert!(
                (a.is_nan() && e.is_nan()) || (a - e).abs() < 1e-12,
                "{a} {e}"
            );
        }
    }

    #[test]
    fn rolling_and_ewm_follow_pandas_missing_value_rules() {
        let nan = f64::NAN;
        let x = [1.0, nan, 3.0, 3.0, 3.0, 7.0];
        close(
            &rolling_mean(&x, 3, 2),
            &[nan, nan, 2.0, 3.0, 3.0, 13.0 / 3.0],
        );
        close(
            &rolling_std(&x, 3, 2),
            &[nan, nan, 2f64.sqrt(), 0.0, 0.0, (16.0f64 / 3.0).sqrt()],
        );
        // Weights decay across the missing row: 3 has 1, 1 has 0.5^2.
        close(&ewm_mean(&[1.0, nan, 3.0], 1.0), &[1.0, 1.0, 3.25 / 1.25]);
        assert_eq!(zscore_fill0(&[5.0; 20], 8), vec![0.0; 20]);
    }

    #[test]
    fn percentiles_count_ties_from_above_on_both_sides() {
        let p = rolling_percentiles(&[1.0, 2.0, 2.0, f64::NAN, 0.0], 3, 2);
        assert!(p[0].0.is_nan() && p[3].0.is_nan());
        assert_eq!(p[2], (1.0, 2.0 / 3.0));
        assert_eq!(p[4], (0.5, 1.0));
        assert_eq!(quantile(&[4.0, 1.0, 3.0, 2.0], 0.1), 1.3);
    }

    #[test]
    fn eigen_decomposition_reconstructs_the_matrix() {
        let a = vec![
            vec![2.0, 0.5, 0.1],
            vec![0.5, 1.0, -0.3],
            vec![0.1, -0.3, 0.7],
        ];
        let (values, v) = eigen_symmetric(a.clone());
        for i in 0..3 {
            for j in 0..3 {
                let r: f64 = (0..3).map(|k| v[i][k] * values[k] * v[j][k]).sum();
                assert!((r - a[i][j]).abs() < 1e-12);
            }
        }
    }
}
