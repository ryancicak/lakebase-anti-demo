// The GCP edition's credits name Google Cloud's own stack, and no AWS or Azure product.

import { cleanup, render } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Credits } from './credits'
import type { CreditsTally } from './credits-tally'
import type { CompetitorDefinition } from './api/types'

vi.mock('./hooks/useReducedMotion', () => ({ useReducedMotion: () => true }))
vi.mock('./audio', () => ({
  playConfirm: vi.fn(),
  playCursor: vi.fn(),
  playOriginalBell: vi.fn(),
  startOriginalCreditsTheme: vi.fn(() => false),
  startOriginalTitleTheme: vi.fn(),
  stopOriginalCreditsTheme: vi.fn(),
  stopOriginalTitleTheme: vi.fn(() => false),
}))

afterEach(cleanup)

function roll(competitor: CompetitorDefinition) {
  const tally: CreditsTally = {
    bouts: 1, lakebaseWins: 1, uncontested: 0, abandoned: 0, competitors: [competitor.short_name],
  }
  return render(<Credits competitors={[competitor]} tally={tally} sound={false} onBack={() => {}} />)
}

describe('the credits roll on a GCP installation', () => {
  it('names Google Cloud’s runners, control plane and region, and no other cloud’s', () => {
    const { container } = roll({
      id: 'alloydb_postgres', name: 'AlloyDB for PostgreSQL', short_name: 'AlloyDB',
      edition: 'ALLOYDB FOR POSTGRESQL EDITION',
    } as CompetitorDefinition)
    const text = container.textContent ?? ''
    // Two c3-highcpu-8 runners, one per lane, driven through instance metadata and guest
    // attributes (GCP design 6.5): no SSM, no Run Command, no SSH.
    expect(text).toContain('Metadata-driven c3-highcpu-8, one per lane')
    expect(text).toContain('Terraform · Google Cloud APIs · Databricks SDK')
    expect(text).toContain('us-west1')
    expect(text).not.toMatch(/\b(AWS|SSM|c7i\.2xlarge|us-west-2|Azure|Run Command|Standard_D8ls_v7|westus2|not executable|in this phase)\b/)
  })

  it('keeps Azure’s names on an Azure installation', () => {
    const { container } = roll({
      id: 'azure_postgres', name: 'Azure Database for PostgreSQL', short_name: 'Azure PostgreSQL',
      edition: 'AZURE DATABASE FOR POSTGRESQL EDITION',
    } as CompetitorDefinition)
    const text = container.textContent ?? ''
    expect(text).toContain('westus2')
    expect(text).not.toMatch(/\b(us-west1|Google Cloud APIs|c3-highcpu-8)\b/)
  })
})
